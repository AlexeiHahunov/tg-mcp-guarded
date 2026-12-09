"""A narrow adapter to BB thread routing, with bounded local subprocesses."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from pathlib import Path

from . import DispatchError
from .publisher import THREAD_PATTERN

THREAD_UNAVAILABLE = frozenset(
    {"thread_not_found", "thread_archived", "environment_not_found"}
)


class ThreadUnavailable(DispatchError):
    pass


@dataclass(frozen=True)
class Profile:
    provider: str
    model: str
    reasoning: str
    tier: str | None = None


SOL = Profile("codex", "gpt-6.2-sol", "high", "fast")
OPUS = Profile("claude-code", "claude-opus-5-5", "max")


class BB:
    def __init__(
        self, executable: str, project: str, workspace: Path, machine: str | None = None
    ):
        self.executable = executable
        self.project = project
        self.workspace = workspace
        self.machine = machine

    async def _run(self, *args, prompt=None):
        process = await asyncio.create_subprocess_exec(
            self.executable,
            "thread",
            *args,
            "--json",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=self.workspace,
        )
        try:
            stdout, _ = await asyncio.wait_for(
                process.communicate(prompt.encode() if prompt else b""), 45
            )
        finally:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await process.wait()
        try:
            response = json.loads(stdout)
        except (ValueError, UnicodeError):
            raise DispatchError("bb_invalid_receipt") from None
        if not isinstance(response, dict):
            raise DispatchError("bb_invalid_receipt")
        if process.returncode or response.get("ok") is False:
            if (response.get("error") or {}).get("code") in THREAD_UNAVAILABLE:
                raise ThreadUnavailable("bb_thread_unavailable")
            raise DispatchError("bb_command_failed")
        return response

    async def available(self, thread_id: str | None) -> bool:
        if not thread_id or not THREAD_PATTERN.fullmatch(thread_id):
            return False
        try:
            response = await self._run("show", thread_id)
        except ThreadUnavailable:
            return False
        thread = response.get("thread")
        if not isinstance(thread, dict) or thread.get("id") != thread_id:
            raise DispatchError("bb_invalid_thread_details")
        environment = response.get("environment") or {}
        workspace = environment.get("path")
        return (
            thread.get("projectId") == self.project
            and not thread.get("archivedAt")
            and not thread.get("deletedAt")
            and thread.get("status") in {"active", "idle"}
            and (self.machine is None or environment.get("hostId") == self.machine)
            and isinstance(workspace, str)
            and Path(workspace).is_dir()
        )

    async def tell(self, thread_id: str, prompt: str) -> str:
        result = await self._run(
            "tell", thread_id, "--mode", "auto", "--message-file", "-", prompt=prompt
        )
        if result.get("threadId") != thread_id:
            raise DispatchError("bb_invalid_tell_receipt")
        return thread_id

    async def spawn(self, profile, title: str, prompt: str) -> str:
        # Keep newlines/control characters and excessive names away from CLI metadata.
        safe_title = " ".join(
            "".join(character for character in title if character.isprintable()).split()
        )[:110]
        options = [
            "--provider",
            profile.provider,
            "--model",
            profile.model,
            "--reasoning-level",
            profile.reasoning,
        ]
        if profile.tier:
            options.extend(("--service-tier", profile.tier))
        if self.machine:
            options.extend(("--machine", self.machine))
        result = await self._run(
            "spawn",
            "--project",
            self.project,
            "--environment",
            str(self.workspace),
            "--title",
            safe_title,
            "--permission-mode",
            "full",
            "--prompt-file",
            "-",
            *options,
            prompt=prompt,
        )
        thread_id = result.get("id")
        if not isinstance(thread_id, str) or not THREAD_PATTERN.fullmatch(thread_id):
            raise DispatchError("bb_invalid_spawn_receipt")
        return thread_id
