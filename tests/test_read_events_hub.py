import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from telethon import types, utils

import mcp_read_events as module
import mcp_server_common as common
import mcp_server_read as read
from tganalytics.infra.event_socket import read_event_socket
from tganalytics.infra.event_spool import EventSpool


ACCOUNT = 100001
OTHER = types.PeerUser(100002)
CHANNEL = types.PeerChannel(200001)
CHAT_ID = utils.get_peer_id(CHANNEL)
CREATURE = types.ReactionEmoji("👾")


def now():
    return datetime.now(timezone.utc).replace(microsecond=0)


def reaction(*, chosen=0, min=False, recent=None, count=1):
    return types.MessageReactions(
        [types.ReactionCount(CREATURE, count, chosen_order=chosen)],
        min=min, recent_reactions=recent,
    )


def owner_reaction(date):
    return types.MessagePeerReaction(types.PeerUser(ACCOUNT), date, CREATURE, my=False)


def dm_edit(reactions, edit_date, *, outgoing=True, edit_hide=True):
    message = types.Message(
        id=15, peer_id=OTHER, from_id=types.PeerUser(ACCOUNT) if outgoing else OTHER,
        date=edit_date - timedelta(days=1), out=outgoing, message="synthetic DM",
        reactions=reactions, edit_date=edit_date, edit_hide=edit_hide,
    )
    return types.UpdateEditMessage(message, pts=42, pts_count=1)


def channel_message(message_id, **kwargs):
    fields = dict(peer_id=CHANNEL, out=True, date=now(), message="synthetic reply",
                  reply_to=types.MessageReplyHeader(reply_to_msg_id=7))
    return types.Message(id=message_id, **(fields | kwargs))


class FixtureTelegram:
    def __init__(self):
        self.handlers = []
        self.dialogs = {}
        self.history = []
        self.dm_history = []
        self.exact_reads = []
        self.history_reads = 0
        self.connects = 0
        self.disconnects = 0
        self.catch_ups = 0
        self.connected = False
        self.transport = False
        self.offline = False
        self.account_id = ACCOUNT
        self._sender = SimpleNamespace(_transport_connected=lambda: self.transport)

    def is_connected(self):
        return self.connected

    async def connect(self):
        self.connects += 1
        await asyncio.sleep(0)
        if self.offline:
            raise OSError("fixture connection lost")
        self.connected = self.transport = True

    async def disconnect(self):
        self.disconnects += 1
        self.connected = self.transport = False

    async def is_user_authorized(self):
        return True

    async def get_me(self):
        return types.User(id=self.account_id)

    async def get_input_entity(self, peer):
        if peer == OTHER.user_id:
            return types.InputPeerUser(OTHER.user_id, 0)
        if peer != CHAT_ID:
            raise ValueError("fixture peer unresolved")
        return types.InputPeerChannel(CHANNEL.channel_id, 0)

    async def get_messages(self, peer, *, ids=None, limit=None, min_id=0, reverse=False):
        if ids is not None:
            self.exact_reads.append((peer, ids))
            return self.dialogs.get(ids)
        marked = utils.get_peer_id(peer)
        assert marked in (CHAT_ID, OTHER.user_id)
        self.history_reads += 1
        history = self.history if marked == CHAT_ID else self.dm_history
        rows = [message for message in history if message.id > min_id]
        return sorted(rows, key=lambda message: message.id, reverse=not reverse)[:limit]

    async def catch_up(self):
        self.catch_ups += 1

    def add_event_handler(self, callback, builder):
        self.handlers.append((callback, builder))

    def remove_event_handler(self, callback):
        self.handlers[:] = [(fn, builder) for fn, builder in self.handlers if fn != callback]

    async def deliver(self, update):
        for callback, builder in self.handlers:
            event = builder.build(update, self_id=ACCOUNT)
            if event is not None:
                if not builder.resolved:
                    await builder.resolve(self)
                if builder.filter(event):
                    await callback(event)

    async def deliver_channel(self, message):
        await self.deliver(types.UpdateNewChannelMessage(message, pts=message.id, pts_count=1))


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    async def safe(fn, *args, operation_type, **kwargs):
        assert operation_type == "api"
        return await fn(*args, **kwargs)

    client = FixtureTelegram()
    monkeypatch.setattr(common, "get_client", lambda: client)
    monkeypatch.setattr(module, "safe_call", safe)
    monkeypatch.delenv("TG_SESSION_PATH", raising=False)
    monkeypatch.delenv("TG_EXPECTED_USERNAME", raising=False)
    ctx = common.MCPServerContext(keep_connected=True)
    path = tmp_path / "ev" / "events.sock"
    hub = module.ReadEventHub(ctx, path, ACCOUNT, {CHAT_ID})
    hub.check_interval = 0.01
    return hub, client, path


async def wait_until(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
@pytest.mark.parametrize("outgoing", [False, True])
async def test_dm_push_exact_read_and_socket_restart_dedup(fixture, outgoing):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        stamp = now()
        full = reaction(recent=[owner_reaction(stamp)])
        client.dialogs[15] = types.Message(
            id=15, peer_id=OTHER, from_id=types.PeerUser(ACCOUNT) if outgoing else OTHER,
            date=now() - timedelta(days=1), out=outgoing, message="synthetic", reactions=full,
        )
        # An incoming message can get a minimized payload without chosen_order.
        raw = reaction() if outgoing else reaction(chosen=None, min=True)
        update = types.UpdateMessageReactions(OTHER, 15, raw)
        waiter = asyncio.create_task(read_event_socket(str(path), timeout_seconds=5))
        await wait_until(lambda: hub.socket.waiters == 1)
        assert not waiter.done()
        _, result = await asyncio.wait_for(asyncio.gather(client.deliver(update), waiter), 0.75)
        event, = result["events"]
        assert event["kind"] == "owner_reaction" and event["outgoing"] is outgoing
        assert event["reactor_id"] == ACCOUNT and event["chat_id"] == OTHER.user_id
        assert event["message_id"] == 15 and event["emoji"] == "👾"
        assert len(event["event_key"]) == 64
        assert client.exact_reads == [(OTHER, 15)]
        assert hub.spool.checkpoint(OTHER.user_id) is None

        # Telegram may report a changed aggregate count after the original reaction.
        full.results[0].count = 2
        client.dialogs[15].message = "edited after the original reaction"
        await client.deliver(update)
        assert not (await read_event_socket(str(path), result["next_cursor"]))["events"]

    assert not path.exists()
    restarted = module.ReadEventHub(hub.ctx, path, ACCOUNT, {CHAT_ID})
    # Keep the original reaction in the accepted time window of a same-second restart.
    restarted._started_at = hub._started_at
    async with restarted.run():
        await wait_until(lambda: restarted.socket.ready)
        full.recent_reactions = None
        await client.deliver(update)
        full.recent_reactions = [owner_reaction(stamp)]
        await client.deliver(update)
        replay = await read_event_socket(str(path))
        assert replay["events"] == [event] and replay["stream_id"] == result["stream_id"]
        assert client.catch_ups == 0  # no first-connect DM backfill


@pytest.mark.asyncio
async def test_foreign_stale_and_unverified_reactions_are_ignored(fixture):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        foreign = types.MessagePeerReaction(OTHER, now(), CREATURE, my=True)
        message = types.Message(id=15, peer_id=OTHER, out=True, date=now(), message="fixture")
        client.dialogs[15] = message
        # Even a misleading `my` does not replace account-selected state.
        message.reactions = reaction(chosen=None, recent=[foreign])
        await client.deliver(types.UpdateMessageReactions(OTHER, 15, message.reactions))
        assert not client.exact_reads
        min_update = types.UpdateMessageReactions(OTHER, 15, reaction(chosen=None, min=True))
        await client.deliver(min_update)
        message.reactions = reaction(min=True, recent=[owner_reaction(now())])
        await client.deliver(min_update)
        message.reactions = reaction(recent=[owner_reaction(now() - timedelta(days=1)), foreign])
        await client.deliver(min_update)
        message.reactions = reaction()
        await client.deliver(types.UpdateMessageReactions(OTHER, 15, reaction(recent=[foreign])))
        await client.deliver(types.UpdateMessageReactions(OTHER, 15, reaction()))
        message.peer_id = types.PeerUser(999999)
        await client.deliver(min_update)
        await client.deliver(types.UpdateMessageReactions(CHANNEL, 15, reaction()))
        assert len(client.exact_reads) == 6
        assert not (await read_event_socket(str(path)))["events"]


@pytest.mark.asyncio
async def test_owner_timestamp_from_update_can_complete_exact_read(fixture):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        client.dialogs[15] = types.Message(
            id=15, peer_id=OTHER, date=now(), out=True, message="fixture", reactions=reaction(),
        )
        raw = reaction(chosen=None, min=True, recent=[owner_reaction(now())])
        await client.deliver(types.UpdateMessageReactions(OTHER, 15, raw))
        event, = (await read_event_socket(str(path)))["events"]
        assert event["reactor_id"] == ACCOUNT and event["reaction_date"]


@pytest.mark.asyncio
@pytest.mark.parametrize("outgoing", [False, True])
async def test_dm_edit_push_uses_complete_message(fixture, outgoing, caplog):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        stamp = hub._started_at
        edit = dm_edit(reaction(recent=[owner_reaction(stamp)]), stamp, outgoing=outgoing)
        with caplog.at_level("INFO", logger=module.__name__):
            await client.deliver(edit)
        event, = (await read_event_socket(str(path)))["events"]
        assert event["kind"] == "owner_reaction" and event["outgoing"] is outgoing
        assert event["reactor_id"] == ACCOUNT and event["chat_id"] == OTHER.user_id
        assert event["message_id"] == 15 and event["emoji"] == "👾"
        assert event["reaction_date"] == stamp.isoformat()
        assert event["message_date"] == edit.message.date.isoformat()
        assert event["message_text"] == edit.message.message
        assert not client.exact_reads
        assert "UpdateEditMessage" in caplog.text and "recorded" in caplog.text
        assert edit.message.message not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("minimized", [False, True], ids=["no-recent-reactions", "minimized"])
async def test_dm_edit_with_incomplete_reactions_reads_exact_message(fixture, minimized):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        stamp = hub._started_at
        own = owner_reaction(stamp)
        snapshot = reaction(chosen=None, min=True, recent=[own]) if minimized else reaction()
        edit = dm_edit(snapshot, stamp, outgoing=False)
        # A minimized update may include a date but still omit the selected emoji.
        full = dm_edit(reaction(recent=[own]), stamp, outgoing=False).message
        client.dialogs[15] = full
        await client.deliver(edit)
        event, = (await read_event_socket(str(path)))["events"]
        assert event["reaction_date"] == stamp.isoformat() and not event["outgoing"]
        assert client.exact_reads == [(OTHER, 15)]


@pytest.mark.asyncio
async def test_dm_text_edit_does_not_replay_stale_or_recorded_reaction(fixture):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        stamp = hub._started_at
        stale = reaction(recent=[owner_reaction(stamp - timedelta(seconds=1))])
        await client.deliver(dm_edit(stale, stamp, edit_hide=False))
        assert not (await read_event_socket(str(path)))["events"]

        own = owner_reaction(stamp)
        await client.deliver(dm_edit(reaction(recent=[own]), stamp))
        original = await read_event_socket(str(path))
        assert len(original["events"]) == 1

        edited = dm_edit(reaction(recent=[own], count=2), stamp + timedelta(seconds=1),
                         edit_hide=False)
        edited.message.message = "updated body"
        await client.deliver(edited)
        assert not (await read_event_socket(str(path), original["next_cursor"]))["events"]
        assert not client.exact_reads


@pytest.mark.asyncio
@pytest.mark.parametrize("edit_first", [False, True])
async def test_dm_edit_and_reaction_updates_share_revision(fixture, edit_first):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        stamp = hub._started_at
        full = reaction(recent=[owner_reaction(stamp)])
        edit = dm_edit(full, stamp)
        client.dialogs[15] = edit.message
        raw = types.UpdateMessageReactions(OTHER, 15, reaction())
        first, second = (edit, raw) if edit_first else (raw, edit)
        await client.deliver(first)
        result = await read_event_socket(str(path))
        assert len(result["events"]) == 1
        await client.deliver(second)
        assert not (await read_event_socket(str(path), result["next_cursor"]))["events"]
        assert hub.spool.db.execute("SELECT reaction_date FROM reaction_revisions").fetchall() == [
            (stamp.isoformat(),),
        ]


@pytest.mark.asyncio
async def test_channel_replies_require_owner_and_local_reply_target(fixture):
    hub, client, path = fixture
    historical = channel_message(10, date=now() - timedelta(days=1))
    client.history = [historical]
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        await client.deliver_channel(historical)
        assert not (await read_event_socket(str(path)))["events"]
        await client.deliver_channel(channel_message(11))
        await client.deliver_channel(channel_message(12, out=False))
        await client.deliver_channel(channel_message(13, via_bot_id=99))
        await client.deliver_channel(channel_message(14, via_business_bot_id=99))
        await client.deliver_channel(channel_message(15, from_id=OTHER))
        await client.deliver_channel(channel_message(16, reply_to=None))
        await client.deliver_channel(channel_message(17, fwd_from=types.MessageFwdHeader(date=now())))
        await client.deliver_channel(channel_message(18, reply_to=types.MessageReplyHeader(
            reply_to_msg_id=7, reply_to_peer_id=types.PeerChannel(200002),
        )))
        await client.deliver_channel(channel_message(19, from_id=types.PeerUser(ACCOUNT)))
        await client.deliver_channel(channel_message(19, message="duplicate with changed body"))
        result = await read_event_socket(str(path))
        assert [event["message_id"] for event in result["events"]] == [11, 19]
        assert [event["sender_id"] for event in result["events"]] == [None, ACCOUNT]
        assert {event["kind"] for event in result["events"]} == {"channel_owner_reply"}
        assert {event["reply_to_message_id"] for event in result["events"]} == {7}
        assert hub.spool.checkpoint(CHAT_ID) == 19


@pytest.mark.asyncio
async def test_reconnect_wakes_waiters_and_recovers_channel_gap(fixture, monkeypatch):
    hub, client, path = fixture
    monkeypatch.setattr(module, "CHANNEL_RECONCILE_PAGE", 2)
    client.history = [channel_message(10)]
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        waiter = asyncio.create_task(read_event_socket(str(path), timeout_seconds=5))
        await wait_until(lambda: hub.socket.waiters == 1)
        client.transport = False
        unavailable = await asyncio.wait_for(waiter, 0.75)
        assert not unavailable["receiver_ready"] and not unavailable["events"]
        missed_reply = channel_message(11)
        client.history.extend([missed_reply, channel_message(12, out=False)])
        await client.deliver_channel(missed_reply)
        assert hub.spool.checkpoint(CHAT_ID) == 10
        client.transport = True
        await wait_until(lambda: hub.socket.ready)
        await client.deliver_channel(missed_reply)
        result = await read_event_socket(str(path))
        assert [event["message_id"] for event in result["events"]] == [11]
        assert hub.spool.checkpoint(CHAT_ID) == 12
        assert client.connects == 1 and client.catch_ups == 1
        # A new update can arrive before the first local probe after auto-reconnect.
        client._sender._reconnect_task = object()
        next_reply = channel_message(15)
        client.history.extend([channel_message(13), channel_message(14), next_reply])
        await client.deliver_channel(next_reply)
        assert hub.spool.checkpoint(CHAT_ID) == 12
        await wait_until(lambda: hub.socket.ready)
        recovered = await read_event_socket(str(path), result["next_cursor"])
        assert [event["message_id"] for event in recovered["events"]] == [13, 14, 15]
        history_reads = client.history_reads
        await asyncio.sleep(0.04)
        assert client.history_reads == history_reads  # no Telegram polling when ready
    assert not client.handlers and client.disconnects == 1


@pytest.mark.asyncio
async def test_http_lifespan_serves_mcp_while_telegram_connect_fails(fixture, monkeypatch):
    hub, client, path = fixture
    client.offline = True
    monkeypatch.setattr(read, "EMBEDDED_EVENTS", True)
    monkeypatch.setattr(read, "ctx", hub.ctx)
    monkeypatch.setenv("TG_EVENT_SOCKET", str(path))
    monkeypatch.setattr(module.ReadEventHub, "from_env", lambda ctx: hub)
    server = read.ReadMCP("fixture", stateless_http=True, json_response=True)
    server.tool()(read.tg_get_events)
    server.tool()(read.tg_auth_status)
    app = server.streamable_http_app()
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18792",
        headers={"accept": "application/json, text/event-stream"},
    ) as http:
        async def call(name):
            response = await http.post("/mcp", json={"jsonrpc": "2.0", "id": 1,
                "method": "tools/call", "params": {"name": name, "arguments": {}}})
            response.raise_for_status()
            result = response.json()["result"]
            assert not result.get("isError"), result
            return result.get("structuredContent") or json.loads(result["content"][0]["text"])

        await wait_until(lambda: client.connects == 1)
        assert not (await call("tg_get_events"))["receiver_ready"]
        client.offline = False
        status, _ = await asyncio.gather(call("tg_auth_status"), hub.ctx.get_manager())
        assert status["authorized"] and status["account"]["id"] == ACCOUNT
        await wait_until(lambda: hub.socket.ready)
        assert (await call("tg_get_events"))["receiver_ready"]
        assert client.connects == 2  # one failed attempt, one recovered shared connection
    assert not path.exists()


@pytest.mark.asyncio
async def test_second_receiver_cannot_take_over_live_socket(fixture):
    hub, client, path = fixture
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        competing = module.ReadEventHub(hub.ctx, path, ACCOUNT, {CHAT_ID})
        with pytest.raises(BlockingIOError):
            async with competing.run():
                pytest.fail("a concurrent event receiver acquired the state-directory lock")
        assert (await read_event_socket(str(path)))["receiver_ready"]
        assert client.connects == 1


def test_reaction_revision_coalesces_missing_dates_and_survives_retention(tmp_path):
    path = tmp_path / "events.sqlite3"
    payload = dict(kind="owner_reaction", chat_id=OTHER.user_id, message_id=15,
                   reactor_id=ACCOUNT, emoji="👾", outgoing=True)
    inactive = EventSpool(path, ACCOUNT, {CHAT_ID})
    assert not inactive.append(payload)
    inactive.close()
    spool = EventSpool(path, ACCOUNT, {CHAT_ID}, max_events=1, allow_dm_reactions=True)
    assert not spool.append(dict(payload, reactor_id=OTHER.user_id))
    assert spool.append(payload)
    date = now()
    assert not spool.append(dict(payload, reaction_date=date.isoformat()))
    for message_id in range(16, 29):
        assert spool.append(dict(payload, message_id=message_id))
    spool.close()

    spool = EventSpool(path, ACCOUNT, {CHAT_ID}, max_events=1, allow_dm_reactions=True)
    assert not spool.append(payload)
    assert not spool.append(dict(payload, reaction_date=date.isoformat()))
    revision = dict(payload, reaction_date=(date + timedelta(seconds=10)).isoformat())
    assert spool.append(revision)
    assert not spool.append(revision)
    assert not spool.append(dict(payload, reaction_date=date.isoformat()))
    spool.close()


def test_unsigned_channel_replies_are_opt_in(tmp_path):
    db = tmp_path / "spool.sqlite"
    payload = dict(kind="channel_owner_reply", chat_id=CHAT_ID, message_id=10,
                   sender_id=None, outgoing=True, reply_to_message_id=7)
    spool = EventSpool(db, ACCOUNT, {CHAT_ID}, include_owner_outgoing=True)
    assert not spool.append(payload)
    spool.close()
    spool = EventSpool(
        db, ACCOUNT, {CHAT_ID}, include_owner_outgoing=True, allow_unsigned_channel_outgoing=True,
    )
    assert spool.append(payload)
    assert not spool.append(dict(payload, text="changed"))
    assert not spool.append(dict(payload, kind="new_message"))
    spool.close()


@pytest.mark.asyncio
async def test_dynamic_watch_scope_watermark_replay_and_unsubscribe(fixture):
    hub, client, path = fixture
    hub.watch_enabled = True
    peer = OTHER.user_id

    def dm(message_id, *, outgoing=False):
        sender = types.PeerUser(ACCOUNT) if outgoing else OTHER
        return types.Message(
            id=message_id, peer_id=OTHER, from_id=sender, out=outgoing, date=now(),
            reply_to=types.MessageReplyHeader(reply_to_msg_id=7), message="body is private",
        )

    client.dm_history = [dm(8)]
    async with hub.run():
        await wait_until(lambda: hub.socket.ready)
        denied = await read_event_socket(str(path), add_peer=peer + 1)
        assert denied["reason_code"] == "peer_unresolved"
        registered = await read_event_socket(str(path), add_peer=peer)
        assert registered["subscription"] == {"chat_id": peer, "watermark": 8}
        assert registered["peer_ids"] == [CHAT_ID]
        assert registered["watched_peer_ids"] == [peer]
        first_revision = registered["transport_revision"]
        client.dm_history.extend([dm(10, outgoing=True), dm(11)])
        for message in client.dm_history[1:]:
            await client.deliver(types.UpdateNewMessage(message, pts=message.id, pts_count=1))
        pushed = await read_event_socket(str(path))
        [event] = pushed["events"]
        assert event["kind"] == "new_message" and event["message_id"] == 11
        assert event["outgoing"] is False and "text" not in event
        assert event["version"] == 1 and event["account_id"] == ACCOUNT
        assert event["sender_id"] == peer and event["reply_to_message_id"] == 7
        recovered = await read_event_socket(str(path), watch_history=peer, after_message_id=8)
        [history] = recovered["history"]["events"]
        assert history["event_key"] == event["event_key"] and history["seq"] == 0
        assert recovered["history"]["complete"] is True

    restarted = module.ReadEventHub(hub.ctx, path, ACCOUNT, {CHAT_ID}, watch_enabled=True)
    async with restarted.run():
        await wait_until(lambda: restarted.socket.ready)
        after = await read_event_socket(str(path), add_peer=peer)
        assert after["subscription"] == registered["subscription"]
        assert after["transport_revision"] != first_revision
        assert after["stream_id"] == registered["stream_id"]
        removed = await read_event_socket(str(path), remove_peer=peer)
        assert removed["watched_peer_ids"] == [] and removed["peer_ids"] == [CHAT_ID]
        await client.deliver(types.UpdateNewMessage(dm(12), pts=12, pts_count=1))
        assert not (await read_event_socket(str(path), after_seq=pushed["next_cursor"]))["events"]
        history = await read_event_socket(str(path), watch_history=peer, after_message_id=8)
        assert history["reason_code"] == "peer_unresolved"
