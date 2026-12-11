"""Hermetic Telegram -> Unix socket -> BB -> material publication checks."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import tempfile
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from tganalytics.dispatcher import DispatchError, TelegramScope
from tganalytics.dispatcher.daemon import event_revision
from tganalytics.dispatcher.registry import Registry
from tganalytics.dispatcher.voice_reply import VoiceReplies
from tganalytics.infra.event_socket import EventSocket
from tganalytics.infra.event_spool import EventSpool

ROOT = Path(__file__).resolve().parents[1]
OWNER_ID = 100009
CHANNEL = -1001000000009
SCOPE = TelegramScope(OWNER_ID, CHANNEL)
CHANNEL_PEER = {"_": "PeerChannel", "channel_id": -CHANNEL - 1_000_000_000_000}
CHAT = 123456
PROJECT = "proj_dispatcher_test"
SUMMARY_TASK = "ai-hahunov-queue-summary"
NOW = datetime(2026, 12, 8, 11, 0, tzinfo=timezone.utc)

FAKE_BB = r"""
import json
import pathlib
import sys

log = pathlib.Path(__file__).with_name("bb.jsonl")
_, tool, method, *args = sys.argv
assert tool == "thread" and args[-1] == "--json"

if method == "show":
    response = {
        "thread": {"id": args[0], "archivedAt": args[0] == "thr_archived",
                   "status": "idle", "projectId": "proj_dispatcher_test"},
        "environment": {"path": str(pathlib.Path.cwd())},
    }
else:
    prompt = sys.stdin.read()
    with log.open("a") as out:
        out.write(json.dumps({"method": method, "args": args, "prompt": prompt}) + "\n")
    response = {"id" if method == "spawn" else "threadId":
                "thr_spawned" if method == "spawn" else args[0]}
print(json.dumps(response))
"""


async def eventually(probe, *, seconds=5):
    async with asyncio.timeout(seconds):
        while not (value := probe()):
            await asyncio.sleep(0.01)
        return value


async def stop_process(process):
    if process.returncode is None:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), 3)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()


class TestTelegram:
    __test__ = False

    def __init__(self, push):
        self.push = push
        self.latest = 100
        self.posts = {}
        self.action_previews = {}
        self.sent = []
        self.downloads = []
        self.download_paths = []
        self.deleted = []
        self.history_queries = []
        self.pause_send = False
        self.send_effect = asyncio.Event()
        self.resume_send = asyncio.Event()
        self.lose_receipt = False
        self.bad_download = False
        self.allowed = [str(CHANNEL)]
        self.action_owner = OWNER_ID
        self.max_message_len = 3900

    async def channel_post(
        self, text, *, reply_to=0, contents=None, outgoing=True, mime_type=None
    ):
        self.latest += 1
        identifier = self.latest
        raw = {
            "id": identifier,
            "peer_id": CHANNEL_PEER,
            "out": outgoing,
            "from_id": None,
            "message": text,
            "date": NOW.isoformat(),
            "reply_to": {"reply_to_msg_id": reply_to} if reply_to else None,
            "media": {"document": {"size": len(contents), "mime_type": mime_type}}
            if contents is not None
            else None,
        }
        self.posts[identifier] = (raw, contents)
        if reply_to:
            await self.push.append(
                {
                    "kind": "channel_owner_reply",
                    "chat_id": CHANNEL,
                    "message_id": identifier,
                    "sender_id": None,
                    "outgoing": outgoing,
                    "reply_to_message_id": reply_to,
                    "date": NOW.isoformat(),
                    "text": text,
                    "has_media": contents is not None,
                }
            )
        return identifier

    async def reaction(self, message, outgoing, *, seconds=1):
        await self.push.append(
            {
                "kind": "owner_reaction",
                "chat_id": CHAT,
                "message_id": message,
                "reactor_id": OWNER_ID,
                "emoji": "👾",
                "outgoing": outgoing,
                "message_date": NOW.isoformat(),
                "message_text": "контекст",
                "reaction_date": (NOW + timedelta(seconds=seconds)).isoformat(),
            }
        )

    async def actions(self, tool, args):
        if tool == "tg_auth_status":
            return {"authorized": True, "account": {"id": self.action_owner}}
        if tool == "tg_get_actions_policy":
            return dict(
                actions_enabled=True,
                require_allowlist=True,
                require_confirmation_text=True,
                require_approval_code=True,
                idempotency_enabled=True,
                enforce_action_process=True,
                direct_telethon_write_guard=True,
                allowed_targets=self.allowed,
                max_message_len=self.max_message_len,
                unsafe_override=False,
            )
        assert args["group"] == str(CHANNEL)
        assert tool in ("tg_send_file", "tg_send_message", "tg_delete_messages")
        if tool == "tg_send_message":
            assert len(args["message_text"]) <= self.max_message_len
        deletion = {}
        if tool == "tg_delete_messages":
            assert args["revoke"] is True
            deletion = dict(target=args["group"], message_ids=args["message_ids"], revoke=True)
        if args.get("dry_run"):
            approval = str(len(self.action_previews))
            self.action_previews[approval] = (
                tool,
                {k: v for k, v in args.items() if k != "dry_run"},
            )
            now = int(datetime.now(timezone.utc).timestamp())
            return dict(
                dry_run=True,
                success=True,
                approval_code=approval,
                confirmation_text_required="fixture-only",
                approval_min_age_sec=0,
                approval_execute_after_ts=now,
                approval_expires_at_ts=now + 30,
                **deletion,
            )
        assert args["confirm"] and args["confirmation_text"] == "fixture-only"
        assert not args.get("force_resend")
        tool_name, preview = self.action_previews.pop(args["approval_code"])
        assert tool_name == tool and all(
            args[key] == value for key, value in preview.items()
        )
        if deletion:
            ids = args["message_ids"]
            assert args["dry_run"] is False and 1 <= len(ids) <= 100
            for mid in ids:
                del self.posts[mid]
            self.deleted.append(ids)
            return dict(success=True, dry_run=False, **deletion)
        data = Path(args["file_path"]).read_bytes() if tool == "tg_send_file" else None
        if data is not None:
            assert args["force_document"] is True
        message = await self.channel_post(
            args.get("caption") or args["message_text"],
            reply_to=args["reply_to_message_id"],
            contents=data,
        )
        self.sent.append(message)
        if self.pause_send:
            self.send_effect.set()
            await self.resume_send.wait()
        if self.lose_receipt:
            self.lose_receipt = False
            return {"success": False, "error_code": "delivery_receipt_unavailable"}
        return {"success": True, "message_id": message}

    async def read(self, tool, args):
        if tool == "tg_auth_status":
            return {"authorized": True, "account": {"id": OWNER_ID}}
        chat = int(args["group"])
        if tool == "tg_get_group_info":
            assert chat == CHAT
            return {
                "type": "user",
                "id": chat,
                "title": "Собеседник",
                "username": "fixture",
            }
        if tool == "tg_get_messages_since":
            assert chat == CHAT
            self.history_queries.append(args)
            anchor = args["offset_id"]
            start = NOW - timedelta(days=3)
            return {
                "read_outcome": {"source_read": True},
                "messages": [
                    {
                        "id": anchor + 5,
                        "date": NOW.isoformat(),
                        "text": "новее отметки",
                        "from_id": CHAT,
                    },
                    {
                        "id": anchor - 1,
                        "date": (start + timedelta(hours=2)).isoformat(),
                        "text": "пришли инвайт в тестовое пространство",
                        "outgoing": False,
                        "from_id": CHAT,
                    },
                    {
                        "id": anchor - 2,
                        "date": start.isoformat(),
                        "text": "обсуждение",
                        "outgoing": True,
                        "from_id": OWNER_ID,
                    },
                    {
                        "id": anchor - 3,
                        "date": (start - timedelta(seconds=1)).isoformat(),
                        "text": "старее окна",
                        "outgoing": True,
                        "from_id": OWNER_ID,
                    },
                ],
            }
        if tool == "tg_get_messages":
            assert chat == CHANNEL
            high = args.get("offset_id") or self.latest + 1
            floor = args.get("min_id", 0)
            rows = []
            for mid in sorted(self.posts, reverse=True):
                if floor < mid < high:
                    raw, _ = self.posts[mid]
                    rows.append(
                        {
                            "id": mid,
                            "text": raw["message"],
                            "reply_to_msg_id": (raw["reply_to"] or {}).get(
                                "reply_to_msg_id"
                            ),
                        }
                    )
            rows = rows[: args["limit"]]
            return {
                "count": len(rows),
                "messages": rows,
                "read_outcome": {"source_read": True},
            }
        message = args["message_id"]
        if tool == "tg_download_media":
            assert chat == CHANNEL
            _, contents = self.posts[message]
            target = Path(args["output_dir"]) / "downloaded"
            assert target.parent.stat().st_mode & 0o077 == 0
            target.write_bytes(b"X" * len(contents) if self.bad_download else contents)
            self.downloads.append(message)
            self.download_paths.append(target)
            return {"success": True, "path": str(target)}
        assert tool == "tg_get_full_message"
        if chat == CHAT:
            raw = {
                "id": message,
                "peer_id": {"user_id": CHAT},
                "out": message == 91,
                "date": NOW.isoformat(),
                "message": "отмеченное сообщение",
            }
        else:
            assert chat == CHANNEL
            if message not in self.posts:
                return {"success": False, "error_code": "message_not_found"}
            raw, _ = self.posts[message]
        return {
            "success": True,
            "message_id": message,
            "raw_message": raw,
            "text": raw["message"],
            "next_text_offset": None,
        }


@asynccontextmanager
async def tool_server(handler, *, extra_routes=()):
    async def rpc(request):
        body = await request.json()
        method = body["method"]
        if method == "notifications/initialized":
            return Response(status_code=202)
        if method == "initialize":
            result = {
                "protocolVersion": body["params"]["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        elif method == "tools/list":
            result = {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in (
                        "tg_auth_status",
                        "tg_get_actions_policy",
                        "tg_send_file",
                        "tg_send_message",
                        "tg_get_group_info",
                        "tg_get_full_message",
                        "tg_get_messages",
                        "tg_get_messages_since",
                        "tg_download_media",
                        "tg_delete_messages",
                    )
                ]
            }
        else:
            assert method == "tools/call"
            params = body["params"]
            payload = await handler(params["name"], params["arguments"])
            result = {"structuredContent": payload, "content": []}
        return JSONResponse({"jsonrpc": "2.0", "id": body["id"], "result": result})

    app = Starlette(routes=[Route("/mcp", rpc, methods=["POST"]), *extra_routes])
    listener = socket.create_server(("127.0.0.1", 0))
    url = "http://127.0.0.1:{}/mcp".format(listener.getsockname()[1])
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            log_level="error",
            lifespan="off",
            timeout_graceful_shutdown=1,
        )
    )
    task = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        await eventually(lambda: server.started)
        yield url
    finally:
        server.should_exit = True
        await task
        listener.close()


class Stand:
    def __init__(self, workspace, state, socket_path, read, actions, tg, registry):
        self.workspace = workspace
        self.read = read
        self.actions = actions
        self.tg = tg
        self.registry = registry
        self.state = state
        self.socket = socket_path
        self.env = os.environ | {
            "TG_EVENT_ACCOUNT_ID": str(OWNER_ID),
            "TG_MATERIALS_CHANNEL_ID": str(CHANNEL),
        }
        self.bb_path = workspace / "bb-fixture"
        self.bb_path.write_text("#!" + sys.executable + "\n" + FAKE_BB)
        self.bb_path.chmod(0o700)

    def bb_calls(self):
        path = self.workspace / "bb.jsonl"
        return (
            [json.loads(line) for line in path.read_text().splitlines()]
            if path.exists()
            else []
        )

    def records(self):
        return [
            dict(item)
            for item in self.registry.db.execute(
                "SELECT * FROM dispatched_events ORDER BY rowid"
            )
        ]

    async def start_dispatcher(self):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "scripts/telegram_event_dispatcher.py"),
            "--project",
            PROJECT,
            "--workspace",
            str(self.workspace),
            "--bb",
            str(self.bb_path),
            "--event-socket",
            str(self.socket),
            "--state-dir",
            str(self.state),
            "--read-url",
            self.read,
            env=self.env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        return process

    async def publish(self, *args):
        return await self.run_cli(
            "publish_material.py",
            "--workspace",
            str(self.workspace),
            "--source-thread",
            "thr_original",
            "--state-dir",
            str(self.state),
            *args,
        )

    async def cleanup(self, *args):
        return await self.run_cli("cleanup_channel.py", "--channel", str(CHANNEL), *args)

    async def run_cli(self, script, *args):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(ROOT / "scripts" / script),
            "--read-url",
            self.read,
            "--actions-url",
            self.actions,
            *args,
            env=self.env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), 10)
            return process.returncode, json.loads(
                stdout if process.returncode == 0 else stderr
            )
        finally:
            await stop_process(process)


@asynccontextmanager
async def stand(tmp_path, *, max_events=100, asr=None, watched=False):
    state_path = tmp_path / "state"
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="tg-") as directory, Registry(
        state_path, SCOPE
    ) as registry:
        path = Path(directory) / "events.sock"
        spool = EventSpool(
            Path(directory) / "events.sqlite3",
            OWNER_ID,
            {CHANNEL},
            max_events=max_events,
            include_owner_outgoing=True,
            allow_dm_reactions=True,
            allow_unsigned_channel_outgoing=True,
        )
        async def subscribe(peer):
            return spool.watch_peer(peer, 0)

        async def unsubscribe(peer):
            spool.unwatch_peer(peer)

        async def history(peer, watermark):
            return {"chat_id": peer, "after_message_id": watermark, "events": [], "complete": True}

        pushed = EventSocket(
            spool, subscribe=subscribe if watched else None,
            unsubscribe=unsubscribe if watched else None, watch_history=history if watched else None,
        )
        await pushed.set_ready(True)
        server = await pushed.start(path)
        tg = TestTelegram(pushed)
        routes = []
        if asr is not None:
            routes = [
                Route("/health", asr),
                Route("/v1/audio/transcriptions", asr, methods=["POST"]),
            ]
        try:
            async with (
                tool_server(tg.read, extra_routes=routes) as read,
                tool_server(tg.actions) as actions,
            ):
                fixture = Stand(tmp_path, state_path, path, read, actions, tg, registry)
                if asr is not None:
                    fixture.env["TG_LOCAL_ASR_URL"] = (
                        read.removesuffix("/mcp") + "/v1/audio/transcriptions"
                    )
                yield fixture
        finally:
            tg.resume_send.set()
            await pushed.set_ready(False)
            server.close()
            await server.wait_closed()
            spool.close()


def test_event_identity_preserves_direction_and_requires_owner():
    event = {
        "kind": "owner_reaction",
        "event_key": "test-key",
        "chat_id": CHAT,
        "message_id": 25,
        "reactor_id": OWNER_ID,
        "emoji": "👾",
        "outgoing": False,
        "reaction_date": "2026-12-08T11:00:00+00:00",
    }
    expected = "👾:2026-12-08T11:00:00+00:00"
    assert event_revision(event, SCOPE) == expected
    assert event_revision(dict(event, outgoing=True), SCOPE) == expected
    assert event_revision(dict(event, reactor_id=CHAT), SCOPE) is None
    assert event_revision(dict(event, reaction_date=""), SCOPE) is None


@pytest.mark.asyncio
async def test_two_publisher_processes_wait_and_verify_each_post(tmp_path):
    async with stand(tmp_path) as test:
        test.tg.pause_send = True
        first = asyncio.create_task(test.publish(
            "--title", "Первый", "--kind", "brief", "--publish-key", "first",
        ))
        second = None
        try:
            await asyncio.wait_for(test.tg.send_effect.wait(), 4)
            second = asyncio.create_task(test.publish(
                "--title", "Второй", "--kind", "brief", "--publish-key", "second",
            ))
            done, _ = await asyncio.wait({second}, timeout=1)
            assert not done
            assert len(test.tg.sent) == 1
        finally:
            test.tg.resume_send.set()
            await asyncio.gather(first, *([second] if second is not None else []))
        rc1, one = first.result()
        rc2, two = second.result()
        assert rc1 == rc2 == 0
        assert test.tg.sent == one["message_ids"] + two["message_ids"]
        for material in (one, two):
            stored = test.registry.publication(material["publish_key"])
            assert stored["message_ids"] == material["message_ids"]


@pytest.mark.asyncio
async def test_publication_reply_opus_revision_and_early_echo(tmp_path):
    html = tmp_path / "deck.html"
    pdf = tmp_path / "deck.pdf"
    html.write_text("<h1>demo</h1>")
    pdf.write_bytes(b"%PDF-1.7\nfixture")
    async with stand(tmp_path) as test:
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            args = (
                "--title",
                "Обзор",
                "--kind",
                "presentation",
                "--summary",
                "кратко о проекте",
                "--publish-key",
                "deck-1",
                "--file",
                str(html),
                "--file",
                str(pdf),
            )
            rc, original = await test.publish(*args)
            assert rc == 0, original
            assert len(original["message_ids"]) == 2
            assert test.tg.sent == test.tg.downloads == original["message_ids"]
            assert original["source_thread_id"] == "thr_original"
            assert original["artifact_paths"] == [str(html), str(pdf)]
            rc, same = await test.publish(*args)
            assert rc == 0 and same["already_published"] is True
            assert test.tg.sent == original["message_ids"]

            parent = original["message_ids"][1]
            for _ in range(7):
                parent = await test.tg.channel_post(
                    "предыдущий реплай", reply_to=parent, outgoing=False
                )
            reply = await test.tg.channel_post("добавь слайд про цены", reply_to=parent)
            calls = await eventually(test.bb_calls)
            assert len(calls) == 1
            job = calls[0]
            assert job["method"] == "spawn" and "claude-opus-5-5" in job["args"]
            assert "deslop" in job["prompt"] and "nevel-slides-mono" in job["prompt"]
            assert "добавь слайд про цены" in job["prompt"]
            assert f"--reply-to {reply}" in job["prompt"]
            assert original["material_id"] in job["prompt"]

            html.write_text("<h1>demo</h1><h2>цены</h2>")
            pdf.write_bytes(b"%PDF-1.7\nfixture revised")
            test.tg.pause_send = True
            task = asyncio.create_task(
                test.publish(
                    *args,
                    "--publish-key",
                    f"tg-reply-{reply}",
                    "--reply-to",
                    str(reply),
                    "--parent-material-id",
                    original["material_id"],
                )
            )
            try:
                await asyncio.wait_for(test.tg.send_effect.wait(), 3)
                # The event arrives before the Actions receipt or the final registry transaction.
                early = test.tg.sent[-1]
                await eventually(
                    lambda: any(
                        item["status"] == "ignored_echo" and item["message_id"] == early
                        for item in test.records()
                    )
                )
                assert test.registry.material_for_message(CHANNEL, early) is None
            finally:
                test.tg.resume_send.set()
                rc, revision = await task
            assert rc == 0, revision
            assert revision["revision"] == 2
            assert revision["parent_material_id"] == original["material_id"]
            assert revision["reply_to_message_id"] == reply
            assert test.registry.material_for_message(CHANNEL, early)["revision"] == 2
            await eventually(lambda: len(test.records()) == 4)
            assert len(test.bb_calls()) == 1
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_brief_tell_archive_fallback_and_legacy_ignore(tmp_path):
    async with stand(tmp_path) as test:
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            rc, normal = await test.publish("--title", "Бриф", "--kind", "brief")
            assert rc == 0, normal
            rc, archived = await test.publish(
                "--title",
                "Старый бриф",
                "--kind",
                "brief",
                "--source-thread",
                "thr_archived",
            )
            assert rc == 0, archived
            legacy = await test.tg.channel_post("бриф старой рутины", outgoing=False)
            await test.tg.channel_post(
                "проверь дату", reply_to=normal["root_message_id"]
            )
            intermediate = await test.tg.channel_post(
                "комментарий бота",
                reply_to=archived["root_message_id"],
                outgoing=False,
            )
            await test.tg.channel_post("обнови бриф", reply_to=intermediate)
            await test.tg.channel_post("старый маршрут", reply_to=legacy)
            await eventually(
                lambda: sum(
                    row["status"] in {"dispatched", "ignored_unregistered"}
                    for row in test.records()
                )
                == 3
            )
            tell, spawn = sorted(
                test.bb_calls(), key=lambda item: item["method"], reverse=True
            )
            assert tell["method"] == "tell" and tell["args"][0] == "thr_original"
            assert "--mode" in tell["args"] and "проверь дату" in tell["prompt"]
            assert spawn["method"] == "spawn" and "claude-opus-5-5" in spawn["args"]
            assert "обнови бриф" in spawn["prompt"]
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_both_reactions_and_restart_deduplication(tmp_path):
    async with stand(tmp_path) as test:
        await test.tg.reaction(88, False)
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            assert test.registry.cursor()[1] == 1
            await test.tg.reaction(90, False)
            await test.tg.reaction(91, True)
            await eventually(
                lambda: sum(item["status"] == "dispatched" for item in test.records())
                == 2
            )
            calls = test.bb_calls()
            assert len(calls) == 2
            contexts = {}
            for job in calls:
                assert job["method"] == "spawn" and "gpt-6.2-sol" in job["args"]
                assert "fast" in job["args"] and "11:00" in job["prompt"]
                assert (
                    "allowlist" in job["prompt"]
                    and "tg-publish-material" in job["prompt"]
                )
                data = json.loads(job["prompt"].split("Данные Telegram (JSON)\n", 1)[1])
                contexts[data["marked"]["message_id"]] = data["marked"]["direction"]
                assert [item["text"] for item in data["history"]] == [
                    "обсуждение",
                    "пришли инвайт в тестовое пространство",
                ]
                assert [item["direction"] for item in data["history"]] == ["out", "in"]
                assert data["peer"]["username"] == "fixture"
            assert contexts == {90: "in", 91: "out"}
            assert sorted(
                (q["offset_id"], q["cutoff_iso"]) for q in test.tg.history_queries
            ) == [
                (90, (NOW - timedelta(days=3)).isoformat()),
                (91, (NOW - timedelta(days=3)).isoformat()),
            ]
            saved = test.registry.cursor()
        finally:
            await stop_process(daemon)

        # Move back the cursor to model redelivery independently of the spool's dedupe.
        test.registry.ingest(saved[0], 1, [])
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor() == saved)
            assert len(test.bb_calls()) == 2
            assert len(test.records()) == 2
            await test.tg.reaction(91, True, seconds=2)
            await eventually(lambda: len(test.bb_calls()) == 3)
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_restart_drains_remaining_events_after_retention_gap(tmp_path):
    async with stand(tmp_path, max_events=2) as test:
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            await test.tg.reaction(90, False)
            await eventually(
                lambda: any(row["status"] == "dispatched" for row in test.records())
            )
        finally:
            await stop_process(daemon)

        for message in (91, 92, 93):
            await test.tg.reaction(message, False)
        daemon = await test.start_dispatcher()
        try:
            await eventually(
                lambda: sum(row["status"] == "dispatched" for row in test.records())
                == 3
            )
            assert [row["message_id"] for row in test.records()] == [90, 92, 93]
            assert len(test.bb_calls()) == 3
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_lost_receipt_and_failed_digest_recover_without_resending(tmp_path):
    path = tmp_path / "report.html"
    path.write_text("<h1>fixture</h1>")
    args = (
        "--title",
        "Отчёт",
        "--kind",
        "report",
        "--file",
        str(path),
        "--publish-key",
        "retry-1",
    )
    async with stand(tmp_path) as test:
        test.tg.lose_receipt = True
        rc, failed = await test.publish(*args)
        assert rc == 1 and failed["error"] == "publication_outcome_unknown"
        assert test.registry.publication("retry-1") is None
        assert test.registry.intents("retry-1")[0]["message_id"] is None
        test.tg.bad_download = True
        rc, failed = await test.publish(*args)
        assert rc == 1 and failed["error"] == "published_document_digest_mismatch"
        assert len(test.tg.sent) == 1 and test.registry.publication("retry-1") is None
        test.tg.bad_download = False
        rc, receipt = await test.publish(*args)
        assert rc == 0, receipt
        assert len(test.tg.sent) == 1
        assert (
            test.registry.publication("retry-1")["root_message_id"] == test.tg.sent[0]
        )

        path.write_text("<h1>different material</h1>")
        rc, failed = await test.publish(*args)
        assert (
            rc == 1
            and failed["error"] == "publish_key_already_bound_to_different_material"
        )
        assert len(test.tg.sent) == 1


@pytest.mark.asyncio
async def test_wrong_owner_and_missing_allowlist_fail_before_preview(tmp_path):
    async with stand(tmp_path) as test:
        args = "--title", "Бриф", "--kind", "brief"
        test.tg.action_owner = CHAT
        rc, failure = await test.publish(*args)
        assert rc == 1 and failure["error"] == "telegram_owner_account_required"
        test.tg.action_owner = OWNER_ID
        test.tg.allowed = []
        rc, failure = await test.publish(*args)
        assert (
            rc == 1
            and failure["error"] == "materials_channel_missing_from_actions_allowlist"
        )
        assert test.tg.sent == [] and test.tg.action_previews == {}


@pytest.mark.asyncio
async def test_long_text_has_a_private_local_context_and_caption_keeps_its_limit(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text('{"private": "fixture"}')
    file = tmp_path / "artifact.pdf"
    file.write_bytes(b"fixture")
    summary = "д" * 2500
    async with stand(tmp_path) as test:
        args = (
            "--title", "Сводка", "--kind", "brief", "--task-key", SUMMARY_TASK,
            "--context-file", str(snapshot), "--publish-key", "summary-1",
        )
        test.tg.max_message_len = 2000
        rc, result = await test.publish(*args, "--summary", summary)
        assert rc == 1 and result["error"] == "actions_message_limit_below_material_length"
        assert test.tg.action_previews == {}

        test.tg.max_message_len = 3900
        rc, result = await test.publish(*args, "--summary", summary)
        assert rc == 0, result
        mid = result["root_message_id"]
        row = test.registry.material_for_message(CHANNEL, mid)
        assert row["context_file"] == str(snapshot)
        assert row["artifact_paths"] == [] and test.tg.downloads == []
        raw, contents = test.tg.posts[mid]
        assert contents is None and summary in raw["message"]
        assert str(snapshot) not in raw["message"]
        assert "fixture" not in raw["message"]
        rc, result = await test.publish(*args, "--summary", summary)
        assert rc == 0 and result["already_published"] is True
        assert test.tg.sent == [mid]

        invalid = (
            (("--summary", "🌿" * 1950), "material_text_too_long"),
            (("--file", str(file), "--summary", "🌿" * 475), "material_caption_too_long"),
            (("--context-file", str(tmp_path)), "material_context_requires_regular_file"),
            (("--context-file", "snapshot.json"), "material_context_requires_absolute_path"),
        )
        for options, error in invalid:
            rc, result = await test.publish(
                "--title", "Сводка", "--kind", "brief", "--dry-run", *options
            )
            assert rc == 1 and result["error"] == error


@pytest.mark.parametrize(
    "url",
    [
        "http://192.0.2.1:18178/v1/audio/transcriptions",
        "http://localhost:18178/v1/audio/transcriptions",
        "http://127.0.0.1:18178/v1/audio/transcriptions?other=1",
    ],
)
def test_voice_reply_restricts_asr_to_explicit_ipv4_loopback(url):
    with pytest.raises(DispatchError, match="expected_loopback_asr_url"):
        VoiceReplies(url)


@pytest.mark.asyncio
async def test_summary_replies_use_sol_and_asr_retry_preserves_original_event(tmp_path):
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text('{"#1": "fixture"}')
    audio = b"fixture owner voice"
    transcription = "утверждаю первый эпик"
    asr_available = False

    async def asr(request):
        if request.method == "GET":
            return JSONResponse({"status": "ok"})
        data = await request.body()
        assert request.url.path == "/v1/audio/transcriptions"
        assert b'name="language"\r\n\r\nru' in data
        assert b'name="response_format"\r\n\r\njson' in data
        assert audio in data
        if not asr_available:
            return Response(status_code=503)
        return JSONResponse({"text": transcription})

    async with stand(tmp_path, asr=asr) as test:
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            rc, summary = await test.publish(
                "--title", "Сводка", "--kind", "brief", "--task-key", SUMMARY_TASK,
                "--context-file", str(snapshot),
            )
            assert rc == 0, summary
            root = summary["root_message_id"]
            voice = await test.tg.channel_post(
                "", reply_to=root, contents=audio, mime_type="audio/ogg"
            )
            deferred = await eventually(
                lambda: next(
                    (row for row in test.records()
                     if row["message_id"] == voice and row["status"] == "pending"
                     and row["attempts"] > 0),
                    None,
                )
            )
            assert json.loads(deferred["payload_json"])["has_media"] is True
            assert test.bb_calls() == []
            assert test.tg.downloads == [voice] and not test.tg.download_paths[0].exists()

            typed = await test.tg.channel_post("второй оставь разовым", reply_to=root)
            await eventually(test.bb_calls)
            typed_job, = test.bb_calls()
            text = json.loads(typed_job["prompt"].split("Данные Telegram и реестра (JSON)\n")[1])
            assert text["owner_reply_message_id"] == typed
            assert text["owner_reply_source"] == "text"
            assert text["owner_reply_transcript"] is None

            asr_available = True
            await eventually(lambda: len(test.bb_calls()) == 2)
            voice_job = test.bb_calls()[1]
            assert all(
                job["method"] == "spawn" and "gpt-6.2-sol" in job["args"]
                for job in (typed_job, voice_job)
            )
            prompt = voice_job["prompt"]
            data = json.loads(prompt.split("Данные Telegram и реестра (JSON)\n")[1])
            assert data["owner_reply"] == data["owner_reply_transcript"] == transcription
            assert data["owner_reply_source"] == "voice"
            assert data["material"]["context_file"] == str(snapshot)
            assert "owner_reply_cli.py" in prompt and f"--reply-to {voice}" in prompt
            assert f"--parent-material-id {summary['material_id']}" in prompt
            assert f"--task-key {SUMMARY_TASK}" in prompt
            assert len(test.tg.downloads) >= 2 and set(test.tg.downloads) == {voice}
            assert not list(test.state.glob("voice-reply-*"))

            rc, acknowledgement = await test.publish(
                "--title", "Сводка", "--kind", "brief", "--task-key", SUMMARY_TASK,
                "--summary", "утвердил первый эпик", "--reply-to", str(voice),
                "--parent-material-id", summary["material_id"],
                "--publish-key", f"tg-reply-{voice}",
            )
            assert rc == 0, acknowledgement
            await test.tg.channel_post("уточни срок", reply_to=acknowledgement["root_message_id"])
            await eventually(lambda: len(test.bb_calls()) == 3)
            prompt = test.bb_calls()[-1]["prompt"]
            assert str(snapshot) in prompt and acknowledgement["material_id"] in prompt
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_cleanup_previews_exact_ids_and_preserves_every_kept_post(tmp_path):
    async with stand(tmp_path) as test:
        ids = [await test.tg.channel_post("fixture") for _ in range(209)]
        keep = {ids[0], ids[100], ids[-1]}
        args = "--keep-ids", ",".join(map(str, sorted(keep)))
        rc, preview = await test.cleanup(*args, "--dry-run")
        assert rc == 0 and preview["delete_count"] == 206
        assert preview["delete_ranges"] == ["102-200", "202-308"]
        assert test.tg.action_previews == {} and test.tg.deleted == []
        assert set(test.tg.posts) == set(ids)

        rc, result = await test.cleanup(*args, "--apply")
        assert rc == 1 and result["error"] == "channel_cleanup_delete_ids_required"
        selection = "--delete-ids", ",".join(preview["delete_ranges"])
        rc, result = await test.cleanup("--keep-ids", f"{ids[0]},900", *selection, "--apply")
        assert rc == 1 and result["error"] == "channel_cleanup_keep_ids_missing:900"
        assert test.tg.action_previews == {} and test.tg.deleted == []

        rc, result = await test.cleanup(*args, "--delete-ids", str(ids[0]), "--apply")
        assert rc == 1 and result["error"] == "channel_cleanup_delete_ids_overlap_keep_ids"
        fresh = await test.tg.channel_post("a fresh post published after the preview")
        rc, result = await test.cleanup(*args, *selection, "--apply")
        assert rc == 0 and result["readback_verified"] is True
        assert set(test.tg.posts) == keep | {fresh}
        assert [len(chunk) for chunk in test.tg.deleted] == [100, 100, 6]
        assert [mid for chunk in test.tg.deleted for mid in chunk] == sorted(set(ids) - keep)
        rc, result = await test.cleanup(*args, *selection, "--apply")
        assert rc == 0 and result["delete_count"] == 0
        assert len(test.tg.deleted) == 3
