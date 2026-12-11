"""Hermes routing crosses the guarded socket, registry and JSON command boundary."""

import asyncio
import json
import os
import shlex
import sqlite3
import sys
import time
from argparse import Namespace
from datetime import datetime, timezone
from hashlib import sha256

import pytest
from starlette.responses import JSONResponse, Response

from scripts.telegram_event_dispatcher import audit
from tganalytics.dispatcher import DispatchError, TelegramScope
from tganalytics.dispatcher.daemon import Dispatcher
from tganalytics.dispatcher.hermes_bridge import WatchRouter
from tganalytics.infra.event_socket import read_event_socket

from tests.test_event_dispatcher import (
    CHANNEL, CHAT, OWNER_ID, SCOPE, eventually, stand, stop_process,
)


class Relay:
    scope = SCOPE

    def __init__(self):
        self.calls = []
        self.fail = False

    async def request(self, operation, **fields):
        self.calls.append((operation, fields))
        if self.fail:
            raise DispatchError("test_lost_ack")
        return {"ok": True}


@pytest.mark.asyncio
async def test_cutover_audit_reports_scope_mismatch(tmp_path):
    async with stand(tmp_path) as test:
        with pytest.raises(DispatchError, match="read_event_scope_unavailable"):
            await audit(Namespace(event_socket=test.socket), TelegramScope(OWNER_ID + 1, CHANNEL))


@pytest.mark.asyncio
async def test_cursor_survives_unknown_hermes_ack_and_legacy_route_remains_exclusive(tmp_path):
    async with stand(tmp_path) as test:
        relay = Relay()
        dispatcher = Dispatcher(test.registry, None, socket=str(test.socket), read_url=test.read, hermes=relay)
        await dispatcher.receive(timeout=0)
        stream, cursor = test.registry.cursor()
        await test.tg.reaction(90, False)
        relay.fail = True
        with pytest.raises(DispatchError, match="lost_ack"):
            await dispatcher.receive(timeout=0)
        assert test.registry.cursor() == (stream, cursor)
        [row] = test.records()
        assert row["status"] == "routing_hermes"
        relay.fail = False
        await dispatcher.receive(timeout=0)
        assert test.registry.cursor()[1] > cursor
        [row] = test.records()
        assert row["status"] == "routed_hermes"
        assert relay.calls[1][1] == relay.calls[2][1]
        assert relay.calls[1][1]["events"][0]["event_key"] == row["event_key"]

        test.registry.ingest(stream, cursor, [])
        dispatcher.legacy_reactions = True
        await dispatcher.receive(timeout=0)
        assert [row["status"] for row in test.records()] == ["routed_hermes"]
        await test.tg.reaction(91, True)
        await dispatcher.receive(timeout=0)
        assert [row["status"] for row in test.records()] == ["routed_hermes", "pending"]
        test.registry.ingest(stream, cursor, [])
        dispatcher.legacy_reactions = False
        await dispatcher.receive(timeout=0)
        assert len(relay.calls) == 3  # Neither previously assigned reaction crossed lanes.


@pytest.mark.asyncio
async def test_reserved_reaction_survives_read_retention_and_route_switch(tmp_path):
    async with stand(tmp_path, max_events=1) as test:
        relay = Relay()
        dispatcher = Dispatcher(
            test.registry, None, socket=str(test.socket), read_url=test.read, hermes=relay
        )
        await dispatcher.receive(timeout=0)
        await test.tg.reaction(90, False)
        relay.fail = True
        with pytest.raises(DispatchError, match="lost_ack"):
            await dispatcher.receive(timeout=0)
        [reserved] = test.records()
        assert reserved["status"] == "routing_hermes"

        await test.tg.reaction(91, True)  # The READ spool evicts the first event.
        relay.fail = False
        dispatcher = Dispatcher(
            test.registry, None, socket=str(test.socket), read_url=test.read,
            hermes=relay, legacy_reactions=True,
        )
        await dispatcher.receive(timeout=0)
        await dispatcher.receive(timeout=0)
        assert [row["status"] for row in test.records()] == ["routed_hermes", "pending"]
        deliveries = [event for _, request in relay.calls for event in request.get("events", [])]
        assert deliveries[0] == deliveries[1]
        assert len(deliveries) == 2
        assert "message_text" not in deliveries[1]
        assert test.records()[0]["payload_json"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("hint,expected_hint", [(None, None), ("@external_peer", "external_peer"), ("?", None)])
async def test_watch_history_precedes_timeout_and_handles_disconnect(monkeypatch, hint, expected_hint):
    from tganalytics.dispatcher import hermes_bridge

    relay = Relay()
    watch = {"watch_id": "w", "winner_key": None, "timeout_at": 100, "chat_id": CHAT, "after_message_id": 41}
    if hint is not None:
        watch["username_hint"] = hint
    watches = [watch]
    requests = []
    connected = True
    subscribed = set()

    async def request(operation, **fields):
        relay.calls.append((operation, fields))
        return {"watches": watches, "now": 101}

    async def event_socket(_path, **args):
        requests.append(args)
        result = {"account_id": OWNER_ID, "receiver_ready": connected, "dynamic_peers": True,
                  "watched_peer_ids": list(subscribed), "transport_revision": "new-transport"}
        if "add_peer" in args:
            assert args.get("username_hint") == expected_hint
            subscribed.add(args["add_peer"])
            result["subscription"] = {"chat_id": CHAT, "watermark": 49}
        if "watch_history" in args:
            assert args["after_message_id"] == 41  # Use the watch's original watermark.
            result["history"] = {"chat_id": CHAT, "after_message_id": 41,
                                 "events": [{"fixture": 42}], "complete": True}
        if "remove_peer" in args:
            subscribed.discard(args["remove_peer"])
        return result

    relay.request = request
    monkeypatch.setattr(hermes_bridge, "read_event_socket", event_socket)
    router = WatchRouter(relay, "fixture")
    await router.tick()
    assert relay.calls == [
        ("active", {}), ("ingest", {"events": [{"fixture": 42}], "historical": True}),
        ("timeouts", {"checks": {"w": "checked"}}),
    ]
    connected = False
    await router.tick()
    assert relay.calls[-1] == ("timeouts", {"checks": {"w": "unavailable"}})
    connected = True
    await router.tick()
    assert [call[0] for call in relay.calls[-3:]] == ["active", "ingest", "timeouts"]
    watches.clear()
    await router.tick()
    assert requests[-1]["remove_peer"] == CHAT and not subscribed


BRIDGE = """
import json
import pathlib
import sys
import time
request = json.load(sys.stdin)
assert request["version"] == 1 and request["account_id"] > 0
with pathlib.Path(__file__).with_suffix(".jsonl").open("a") as log:
    log.write(json.dumps(request) + "\\n")
print(json.dumps({"ok": True, "watches": [], "now": 0}))
"""


@pytest.mark.asyncio
async def test_publisher_binds_epic_draft_to_staged_attachment_bytes(tmp_path):
    async with stand(tmp_path) as test:
        bridge = tmp_path / "bridge"
        bridge.write_text(f"#!{sys.executable}\n" + BRIDGE)
        bridge.chmod(0o700)
        test.env["TG_HERMES_BRIDGE"] = str(bridge)
        draft = tmp_path / "epic-draft/fixture/epic-draft.md"
        draft.parent.mkdir(parents=True)
        draft.write_text("# Fixture\n\nСтатус: черновик\n")
        args = (
            "--title", "Утверждение эпика", "--kind", "other", "--publish-key", "draft-1",
            "--task-key", "hermes:t_1234abcd", "--file", str(draft),
        )
        rc, result = await test.publish(*args)
        assert rc == 0, result
        rc, duplicate = await test.publish(*args)
        assert rc == 0 and duplicate["already_published"]
        rows = [json.loads(line) for line in bridge.with_suffix(".jsonl").read_text().splitlines()]
        prepared = [row for row in rows if row["operation"] == "prepare_publication"]
        assert len(prepared) == 2 and prepared[0] == prepared[1]
        assert prepared[0]["epic_draft"] == {
            "path": str(draft.resolve()), "sha256": sha256(draft.read_bytes()).hexdigest(),
        }


@pytest.mark.asyncio
async def test_verified_text_and_voice_replies_keep_legacy_materials_in_bb(tmp_path):
    audio = b"fixture owner voice"
    transcript = "Решение: утвердить этап."
    asr_available = False

    async def asr(request):
        if request.method == "GET":
            return JSONResponse({"status": "ok"})
        assert audio in await request.body()
        if not asr_available:
            return Response(status_code=503)
        return JSONResponse({"text": transcript})

    async with stand(tmp_path, asr=asr) as test:
        bridge = tmp_path / "bridge"
        bridge.write_text(f"#!{sys.executable}\n" + BRIDGE)
        bridge.chmod(0o700)
        test.env["TG_HERMES_BRIDGE"] = str(bridge)
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0])
            html = tmp_path / "fixture.html"
            pdf = tmp_path / "fixture.pdf"
            html.write_text("<h1>fixture</h1>")
            pdf.write_bytes(b"%PDF-1.7\nfixture")
            rc, material = await test.publish(
                "--title", "Контрольный пост", "--kind", "presentation", "--publish-key", "p1",
                "--task-key", "hermes:epic:fixture", "--file", str(html), "--file", str(pdf),
            )
            assert rc == 0, material
            root, attachment = material["message_ids"]
            await test.tg.channel_post("добавь дату", reply_to=attachment)
            voice = await test.tg.channel_post("", reply_to=root, contents=audio, mime_type="audio/ogg")
            await eventually(lambda: any(
                row["message_id"] == voice and row["status"] == "pending" and row["attempts"] > 0
                for row in test.records()
            ))
            rc, legacy = await test.publish("--title", "Старый бриф", "--kind", "brief")
            assert rc == 0, legacy
            await test.tg.channel_post("уточни срок", reply_to=legacy["root_message_id"])
            await eventually(test.bb_calls)
            asr_available = True
            await eventually(lambda: sum(row["status"] == "routed_hermes" for row in test.records()) == 2)
            payloads = [json.loads(line) for line in bridge.with_suffix(".jsonl").read_text().splitlines()]
            publications = [item for item in payloads if item["operation"] == "register_publication"]
            assert publications[0]["receipt"]["message_ids"] == [root, attachment]
            replies = [item for item in payloads if item["operation"] == "owner_reply"]
            assert {item["matched_parent"]: item["text"] for item in replies} == {
                attachment: "добавь дату", root: transcript,
            }
            assert all(item["receipt"] == publications[0]["receipt"] for item in replies)
            assert len(test.bb_calls()) == 1
            assert "уточни срок" in test.bb_calls()[0]["prompt"]
        finally:
            await stop_process(daemon)


@pytest.mark.asyncio
async def test_optional_real_sqlite_round_trip(tmp_path):
    """Run the same wire contract against the actual Hermes Ops candidate when provided."""
    python = os.environ.get("TEST_KANBAN_PYTHON")
    project = os.environ.get("TEST_KANBAN_OPS_ROOT")
    if not python or not project:
        pytest.skip("set TEST_KANBAN_PYTHON and TEST_KANBAN_OPS_ROOT for live local SQLite")
    home, state, epics = (tmp_path / name for name in ("hermes", "ops", "epics"))
    home.mkdir(mode=0o700)
    state.mkdir(mode=0o700)
    epic = epics / "fixture"
    epic.mkdir(parents=True)
    for name in ("AGENTS", "DECISIONS"):
        (epic / f"{name}.md").write_text(f"# {name}\n\nOriginal text.\n")
    env = os.environ | {"HERMES_HOME": str(home), "HERMES_KANBAN_HOME": str(home), "PYTHONPATH": project}
    revision = await asyncio.create_subprocess_exec(
        python, "-c", "from hermes_ops import HERMES_REVISION; print(HERMES_REVISION)",
        cwd=project, env=env, stdout=asyncio.subprocess.PIPE,
    )
    version, _ = await revision.communicate()
    (home / "hops.json").write_text(json.dumps({
        "hermes_revision": version.decode().strip(), "state": str(state), "epics_root": str(epics),
    }))
    scope = state / "telegram.json"
    scope.write_text(json.dumps({"version": 1, "account_id": OWNER_ID, "channel_id": CHANNEL}))
    scope.chmod(0o600)
    migrate = await asyncio.create_subprocess_exec(python, "-m", "hermes_ops.cli", "db", "migrate",
                                                   cwd=project, env=env)
    assert await migrate.wait() == 0
    bridge = tmp_path / "bridge"
    command = [python, "-m", "hermes_ops.telegram", "--home", str(home)]
    bridge.write_text("#!/bin/sh\ncd " + shlex.quote(project) + "\nexec " +
                      " ".join(shlex.quote(value) for value in command) + ' "$@"\n')
    bridge.chmod(0o700)

    fixture_script = """
import json
from pathlib import Path
import sys
import time

from hermes_cli import kanban_db as kb
from hermes_ops.board import Board
from hermes_ops.contracts import CardSpec, Claim, WatchSpec

home, state, epics = map(Path, sys.argv[1:4])
chat = int(sys.argv[4])
board = Board(home, state, epics)
result = {}
now = int(time.time())
for ref, sender, deadline in (("msg", chat, now+30), ("timer", chat+1, now+8)):
    card = board.create_card(CardSpec("deals", "deal-worker", ref, f"fixture:{ref}", "fixture",))
    with board.connect() as conn:
        claimed = kb.claim_task(conn, card, expect_assignee="deal-worker")
    claim = Claim(card, claimed.assignee, claimed.current_run_id, claimed.claim_lock)
    board.wait_for_reply(claim, WatchSpec(ref, chat, 20, deadline, sender_id=sender))
    result[ref] = card
print(json.dumps(result))
"""
    fixture = await asyncio.create_subprocess_exec(
        python, "-c", fixture_script, str(home), str(state), str(epics), str(CHAT),
        cwd=project, env=env, stdout=asyncio.subprocess.PIPE,
    )
    output, _ = await fixture.communicate()
    assert fixture.returncode == 0
    cards = json.loads(output)

    transcript = "Запиши решение продолжить работу."
    audio = b"synthetic audio"

    async def asr(request):
        if request.method == "GET":
            return JSONResponse({"status": "ok"})
        assert audio in await request.body()
        return JSONResponse({"text": transcript})

    async with stand(tmp_path, asr=asr, watched=True) as test:
        test.env["TG_HERMES_BRIDGE"] = str(bridge)
        daemon = await test.start_dispatcher()
        try:
            await eventually(lambda: test.registry.cursor()[0], seconds=12)
            await test.tg.reaction(90, False)
            await test.tg.reaction(90, False)
            async with asyncio.timeout(10):
                while CHAT not in (await read_event_socket(str(test.socket))).get("watched_peer_ids", []):
                    await asyncio.sleep(0.01)
            sent_at = time.monotonic()
            stamp = datetime.now(timezone.utc).isoformat()
            await test.tg.push.append({
                "kind": "new_message", "chat_id": CHAT, "message_id": 21, "sender_id": CHAT,
                "outgoing": False, "date": stamp, "reply_to_message_id": 19,
                "has_media": False, "media_type": None, "watch_message": True,
            })

            def result_for(watch):
                with sqlite3.connect(home / "kanban.db") as conn:
                    row = conn.execute(
                        "SELECT t.status, w.winner_kind FROM tasks t JOIN hah_chat_watches w ON t.id=w.card_id "
                        "WHERE t.id=? AND w.watch_id=?", (cards[watch], watch),
                    ).fetchone()
                return row if row[0] == "ready" else None

            assert await eventually(lambda: result_for("msg"), seconds=10) == ("ready", "reply")
            print(f"SQLite watch ready after {time.monotonic() - sent_at:.3f}s")
            rc, material = await test.publish(
                "--title", "Решение по эпику", "--kind", "brief", "--task-key", "hermes:epic:fixture",
                "--publish-key", "fixture-epic-publication",
            )
            assert rc == 0, material
            await test.tg.channel_post("", reply_to=material["root_message_id"], contents=audio, mime_type="audio/ogg")
            await eventually(lambda: sum(row["status"] == "routed_hermes" for row in test.records()) == 2, seconds=12)
            assert "продолжить работу." in (epic / "DECISIONS.md").read_text()
            assert await eventually(lambda: result_for("timer"), seconds=14) == ("ready", "timeout")
            with sqlite3.connect(home / "kanban.db") as conn:
                assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 3
                assert conn.execute("SELECT COUNT(*) FROM hah_tg_posts").fetchone()[0] == 1
                assert conn.execute("PRAGMA quick_check").fetchone() == ("ok",)
            assert not test.bb_calls()
        finally:
            await stop_process(daemon)
