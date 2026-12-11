"""Opt-in Hermes routing through a local versioned request command."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path

from ..infra.event_socket import read_event_socket
from ..infra.peer_subscription import PeerSubscriptionError, username_hint
from . import DispatchError

LOG = logging.getLogger(__name__)
VERSION = 1
INBOUND = "new_message"
REACTION = "owner_reaction"
OWNER_REPLY = "channel_owner_reply"
NATIVE_PUBLICATION_PREFIX = "hops:"


def hermes_material(task_key):
    return isinstance(task_key, str) and task_key.startswith("hermes:")


class _HermesBridge:
    def __init__(self, scope):
        self.scope = scope

    async def request(self, operation, **fields):
        data = json.dumps({
            "version": VERSION, "operation": operation, "account_id": self.scope.owner_id,
            "channel_id": self.scope.channel_id, **fields,
        }, ensure_ascii=False).encode()
        output, returncode = await self._exchange(data)
        try:
            response = json.loads(output)
        except ValueError:
            response = None
        if (
            returncode != 0
            or not isinstance(response, dict)
            or response.get("ok") is not True
        ):
            code = response.get("error") if isinstance(response, dict) else None
            errors = {
                "Conflict": "hermes_bridge_conflict",
                "FileNotFoundError": "hermes_bridge_configuration_missing",
                "IntegrityError": "hermes_bridge_integrity_error",
                "OperationalError": "hermes_bridge_sqlite_unavailable",
                "ValueError": "hermes_bridge_invalid_request",
            }
            raise DispatchError(errors.get(code, "hermes_bridge_rejected_request"))
        return response

    def receipt(self, material):
        return {key: material[key] for key in ("publish_key", "task_key", "material_id", "message_ids")} | {
            "chat_id": self.scope.channel_id,
        }


class HermesBridge(_HermesBridge):
    def __init__(self, executable: Path, scope):
        super().__init__(scope)
        if not executable.is_absolute() or not executable.is_file():
            raise DispatchError("hermes_bridge_requires_absolute_executable")
        self.executable = executable

    async def _exchange(self, data):
        try:
            process = await asyncio.create_subprocess_exec(
                str(self.executable), "request", stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            )
        except OSError:
            raise DispatchError("hermes_bridge_unavailable") from None
        try:
            output, _ = await asyncio.wait_for(process.communicate(data), 10)
        except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await process.wait()
            if isinstance(exc, asyncio.TimeoutError):
                raise DispatchError("hermes_bridge_timeout") from None
            raise
        return output, process.returncode


class StdioHermesBridge(_HermesBridge):
    """Ask the supervising worker to prepare and register its own publication."""

    async def _exchange(self, data):
        sys.stdout.buffer.write(data + b"\n")
        sys.stdout.buffer.flush()
        return sys.stdin.buffer.readline(4096), 0


class WatchRouter:
    """Maintain READ subscriptions and bound history checks outside the BB work queue."""

    def __init__(self, bridge, socket):
        self.bridge = bridge
        self.socket = socket
        self.reconciled = set()
        self.deadline_checks = {}
        self.generation = 0
        self.ready = False
        self.transport_revision = None

    def stream_gap(self):
        self.generation += 1
        self.reconciled.clear()
        self.deadline_checks.clear()

    async def _socket(self, **command):
        result = await read_event_socket(self.socket, limit=1, **command)
        if result.get("account_id") != self.bridge.scope.owner_id:
            return {}
        return result

    async def _check_peer(self, chat, watches, registered, due):
        unchecked = {watch["watch_id"] for watch in watches} - self.reconciled
        needs_deadline = due - self.deadline_checks.keys()
        if chat not in registered:
            command = {"add_peer": chat}
            for watch in watches:
                if watch.get("username_hint") is not None:
                    try:
                        command["username_hint"] = username_hint(watch["username_hint"])
                    except PeerSubscriptionError:
                        continue
                    break
            answer = await self._socket(**command)
            ack = answer.get("subscription") or {}
            if ack.get("chat_id") != chat or type(ack.get("watermark")) is not int:
                return {watch_id: "unavailable" for watch_id in due}

        selected = unchecked | needs_deadline
        if selected:
            minimum = min(w["after_message_id"] for w in watches if w["watch_id"] in selected)
            answer = await self._socket(watch_history=chat, after_message_id=minimum)
            history = answer.get("history") or {}
            if history.get("chat_id") != chat or history.get("after_message_id") != minimum:
                return {watch_id: "unavailable" for watch_id in due}
            if history["events"]:
                await self.bridge.request("ingest", events=history["events"], historical=True)
            result = "checked" if history["complete"] else "truncated"
            self.reconciled.update(selected)
            self.deadline_checks.update(dict.fromkeys(needs_deadline, result))
        return {watch_id: self.deadline_checks[watch_id] for watch_id in due}

    async def tick(self):
        report = await self.bridge.request("active")
        watches = [watch for watch in report["watches"] if not watch["winner_key"]]
        active = {watch["watch_id"] for watch in watches}
        self.reconciled.intersection_update(active)
        self.deadline_checks = {key: value for key, value in self.deadline_checks.items() if key in active}
        # Telegram timestamps have second precision. Let the deadline second finish.
        due = {watch["watch_id"] for watch in watches if watch["timeout_at"] < report["now"]}
        status = await self._socket()
        ready = bool(status.get("receiver_ready") and status.get("dynamic_peers")
                     and isinstance(status.get("watched_peer_ids"), list))
        revision = status.get("transport_revision")
        if self.ready and (not ready or self.transport_revision != revision):
            self.stream_gap()
        self.ready = ready
        self.transport_revision = revision
        if not ready:
            if due:
                await self.bridge.request("timeouts", checks=dict.fromkeys(due, "unavailable"))
            return
        generation = self.generation
        subscribed = set(status["watched_peer_ids"])
        peers = {}
        for watch in watches:
            peers.setdefault(watch["chat_id"], []).append(watch)

        semaphore = asyncio.Semaphore(4)

        async def check(chat, group):
            expired = {watch["watch_id"] for watch in group} & due
            async with semaphore:
                try:
                    return await self._check_peer(chat, group, subscribed, expired)
                except (DispatchError, OSError, ValueError, asyncio.TimeoutError):
                    LOG.warning("Hermes watch history check failed")
                    return dict.fromkeys(expired, "unavailable")

        # Service expiring watches first when more than four peers need READ.
        checks = {}
        ordered = sorted(peers.items(), key=lambda item: min(w["timeout_at"] for w in item[1]))
        for result in await asyncio.gather(*(check(chat, group) for chat, group in ordered)):
            checks.update(result)
        if generation != self.generation:
            # A socket gap reported during this batch invalidates cached history coverage.
            self.reconciled.clear()
            self.deadline_checks.clear()
        elif checks:
            await self.bridge.request("timeouts", checks=checks)
        for chat in subscribed - peers.keys():
            await self._socket(remove_peer=chat)

    async def run(self):
        while True:
            try:
                await self.tick()
            except (DispatchError, OSError, ValueError, asyncio.TimeoutError):
                LOG.warning("Hermes Telegram watch synchronization interrupted")
            await asyncio.sleep(2)
