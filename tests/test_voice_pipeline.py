"""HAH-109 exercises real TL objects and local transports without Telegram auth."""

from __future__ import annotations

import asyncio
import copy
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from telethon import errors, functions as rpc, types as tl, utils

import mcp_read_events
import mcp_server_actions
import mcp_server_read
from mcp_read_voice import VoiceReader
from mcp_voice_business import business_operation
from mcp_voice_delivery import VoiceDelivery, VoiceDeliverySocket
from tganalytics.dispatcher import TelegramScope
from tganalytics.dispatcher.daemon import Dispatcher
from tganalytics.dispatcher.registry import Registry
from tganalytics.domain.voice_protocol import WORD_JOINER, chunk_text, quote, reply_chunks, utf16_len
from tganalytics.infra import voice_telegram
from tganalytics.infra.event_socket import EventSocket
from tganalytics.infra.event_spool import EventSpool
from tganalytics.infra.voice_delivery_journal import VoiceDeliveryJournal
from tganalytics.infra.voice_ipc import VoiceKey, VoiceScope, voice_request
from tganalytics.voice_worker import VoiceWorker
from tganalytics.voice_worker.queue import VoiceQueue

OWNER, DM, BOT, BASIC, MEGA, CHANNEL = 10, 20, 21, 30, 40, 50
WATCH = -1_000_000_000_050
DOC, MID, AUDIO = 1001, 123, b"OggS-audio"
TRANSCRIPT = "Проверка кириллицы и emoji 😀"
ASR_HEALTH = {
    "status": "ok",
    "engine": "transcribe.cpp",
    "model": "parakeet-ultra",
    "backend": "MTL0",
}


@pytest.fixture
def scope():
    return VoiceScope("policy", OWNER, int(time.time()) - 30)


def now():
    return datetime.now(timezone.utc).replace(microsecond=0)


class FakeVoiceStream:
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.closed = False

    async def __anext__(self):
        try:
            return next(self.chunks)
        except StopIteration:
            raise StopAsyncIteration from None

    async def close(self):
        self.closed = True


class FakeTelegram:
    def __init__(self):
        self.me = tl.User(id=OWNER, is_self=True, premium=True)
        self.dm = tl.User(id=DM, access_hash=200)
        self.bot = tl.User(id=BOT, bot=True, access_hash=300)
        self.members = 5
        self.broadcast = tl.Channel(
            id=CHANNEL,
            title="channel",
            photo=tl.ChatPhotoEmpty(),
            date=now(),
            broadcast=True,
            access_hash=1,
        )
        self.raw = []
        self.edits = []
        self.sends = []
        self.dialog_folders = []
        self.unresolved_dm = False
        self.disconnect_rpc_error = None
        self.lost_ack = False
        self.lost_edit_ack = False
        self.fail_send_with = None
        self.detach_reply = False
        self.members_after_send = None
        self.users = {OWNER: self.me, DM: self.dm, BOT: self.bot}
        self.messages = {}
        self.bot_connection = []
        self.limit = 4096
        self.stream = None

    @staticmethod
    def marked(peer):
        return OWNER if isinstance(peer, tl.InputPeerSelf) else utils.get_peer_id(peer)

    async def get_me(self):
        return self.me

    async def get_input_entity(self, peer):
        if isinstance(peer, tl.PeerUser):
            if peer.user_id == DM and self.unresolved_dm:
                raise ValueError("fixture deliberately unresolved")
            user = self.users[peer.user_id]
            return tl.InputPeerUser(user.id, user.access_hash or 1)
        if isinstance(peer, tl.PeerChannel):
            return tl.InputPeerChannel(peer.channel_id, 41)
        raise ValueError("unknown fixture peer")

    async def get_dialogs(self, *, folder, limit):
        assert limit == 50
        self.dialog_folders.append(folder)
        if folder == 1:
            self.unresolved_dm = False
        return []

    async def get_entity(self, peer):
        return self.users[self.marked(peer)]

    async def get_messages(self, peer, *, ids):
        return self.messages.get((self.marked(peer), ids))

    def iter_download(self, media, *, file_size, request_size):
        assert media.document.size == file_size
        assert request_size == 512 * 1024
        self.stream = FakeVoiceStream([AUDIO[:4], AUDIO[4:]])
        return self.stream

    def voice(
        self,
        peer=None,
        *,
        mid=MID,
        sender=None,
        out=False,
        caption="",
        entities=None,
        date=None,
        edited=False,
        ttl=None,
        round=False,
        post=False,
        size=len(AUDIO),
    ):
        peer = peer or tl.PeerUser(OWNER)
        document = tl.Document(
            id=DOC,
            access_hash=10,
            file_reference=b"file",
            date=now(),
            mime_type="audio/ogg",
            size=size,
            dc_id=2,
            attributes=[tl.DocumentAttributeAudio(duration=3, voice=True)],
        )
        media = tl.MessageMediaDocument(document=document, ttl_seconds=ttl, round=round)
        message = tl.Message(
            id=mid,
            peer_id=peer,
            date=date or now(),
            message=caption,
            out=out,
            from_id=tl.PeerUser(sender) if sender else None,
            media=media,
            entities=entities,
            edit_date=now() if edited else None,
            post=post,
        )
        self.messages[(self.marked(peer), mid)] = message
        return message

    def as_event(self, message):
        chat = (
            self.broadcast
            if message.peer_id == tl.PeerChannel(CHANNEL)
            else (self.users.get(getattr(message.peer_id, "user_id", None)))
        )
        return SimpleNamespace(message=message, chat=chat, input_chat=None)

    async def __call__(self, request, **kwargs):
        self.raw.append(request)
        if isinstance(request, rpc.help.GetConfigRequest):
            return SimpleNamespace(caption_length_max=1024, message_length_max=self.limit)
        if isinstance(request, rpc.help.GetAppConfigRequest):
            return tl.help.AppConfig(
                1,
                tl.JsonObject(
                    [
                        tl.JsonObjectValue(
                            "caption_length_limit_premium", tl.JsonNumber(self.limit)
                        ),
                        tl.JsonObjectValue("caption_length_limit_default", tl.JsonNumber(1024)),
                    ]
                ),
            )
        if isinstance(request, rpc.messages.GetFullChatRequest):
            cid = request.chat_id
            chat = tl.Chat(cid, "small", tl.ChatPhotoEmpty(), self.members or 0, now(), 0)
            participants = tl.ChatParticipants(
                cid,
                [tl.ChatParticipant(OWNER + n, OWNER, now()) for n in range(self.members or 0)],
                1,
            )
            return SimpleNamespace(
                full_chat=tl.ChatFull(cid, "", participants, None, tl.PeerNotifySettings()),
                chats=[chat],
            )
        if isinstance(request, rpc.channels.GetFullChannelRequest):
            cid = request.channel.channel_id
            chat = (
                self.broadcast
                if cid == CHANNEL
                else tl.Channel(
                    cid,
                    "small",
                    tl.ChatPhotoEmpty(),
                    now(),
                    megagroup=True,
                    access_hash=41,
                )
            )
            full = tl.ChannelFull(
                cid,
                "",
                0,
                0,
                0,
                tl.PhotoEmpty(1),
                tl.PeerNotifySettings(),
                [],
                0,
                0,
                default_send_as=None,
                participants_count=self.members,
            )
            return SimpleNamespace(full_chat=full, chats=[chat])
        if isinstance(request, rpc.messages.GetHistoryRequest):
            rows = [
                msg
                for (cid, mid), msg in self.messages.items()
                if cid == self.marked(request.peer) and mid > request.min_id
            ]
            return tl.messages.Messages(
                sorted(rows, key=lambda msg: msg.id, reverse=True)[: request.limit], [], [], []
            )
        if isinstance(request, rpc.messages.EditMessageRequest):
            assert kwargs == {"flood_sleep_threshold": 0}
            if utf16_len(request.message) > self.limit:
                raise errors.MediaCaptionTooLongError(request)
            msg = copy.copy(self.messages[(self.marked(request.peer), request.id)])
            msg.message = request.message
            msg.entities = [
                (
                    tl.MessageEntityMentionName(
                        entity.offset, entity.length, entity.user_id.user_id
                    )
                    if isinstance(entity, tl.InputMessageEntityMentionName)
                    else entity
                )
                for entity in request.entities
            ]
            msg.edit_date = now()
            self.messages[(self.marked(request.peer), request.id)] = msg
            self.edits.append(request)
            if self.lost_edit_ack:
                self.lost_edit_ack = False
                raise ConnectionError("lost edit ACK")
            return True
        if isinstance(request, rpc.messages.SendMessageRequest):
            assert kwargs == {"flood_sleep_threshold": 0}
            if self.fail_send_with:
                klass, wait = self.fail_send_with
                self.fail_send_with = None
                raise klass(request=request, capture=wait)
            self.sends.append(request)
            peer = self.marked(request.peer)
            mid = max(mid for (cid, mid) in self.messages if cid == peer) + 1
            reply = (
                None
                if self.detach_reply
                else tl.MessageReplyHeader(
                    reply_to_msg_id=request.reply_to.reply_to_msg_id,
                )
            )
            stored_text = request.message.strip()
            self.messages[(peer, mid)] = tl.Message(
                id=mid,
                peer_id=utils.resolve_id(peer)[1](utils.resolve_id(peer)[0]),
                date=now(),
                message=stored_text,
                out=True,
                from_id=tl.PeerUser(OWNER),
                reply_to=reply,
                entities=request.entities if request.message == stored_text else [],
                silent=request.silent,
            )
            if self.members_after_send is not None:
                self.members = self.members_after_send
            if self.lost_ack:
                self.lost_ack = False
                raise ConnectionError("lost reply ACK")
            return tl.UpdateShortSentMessage(mid, pts=0, pts_count=0, date=now(), out=True)
        if isinstance(request, rpc.account.GetConnectedBotsRequest):
            return tl.account.ConnectedBots(self.bot_connection, list(self.users.values()))
        if isinstance(request, rpc.account.UpdateConnectedBotRequest):
            assert request.deleted and request.bot.user_id == BOT
            if self.disconnect_rpc_error:
                raise self.disconnect_rpc_error
            self.bot_connection = []
            return True
        raise AssertionError(type(request).__name__)


@pytest.fixture
def telegram(monkeypatch):
    async def guarded(
        method,
        *args,
        operation_type,
        max_retries,
        redact_errors,
        flood_wait_errors,
        **kwargs,
    ):
        assert (operation_type, max_retries, redact_errors) == ("api", 0, True)
        assert set(flood_wait_errors) == {
            errors.FloodWaitError,
            errors.FloodPremiumWaitError,
            errors.SlowModeWaitError,
        }
        return await method(*args, **kwargs)

    monkeypatch.setattr(voice_telegram, "safe_call", guarded)
    return FakeTelegram()


def owner_context(telegram):
    return SimpleNamespace(client=telegram, get_manager=AsyncMock())


def payload(peer=OWNER, *, transcript=TRANSCRIPT, source=MID, document=DOC):
    return {
        "operation": "deliver_voice_transcript",
        "account_id": OWNER,
        "chat_id": peer,
        "source_message_id": source,
        "document_id": document,
        "transcript": transcript,
    }


@pytest.fixture
def delivery(tmp_path, telegram, scope):
    journal = VoiceDeliveryJournal(tmp_path / "voice-deliveries.sqlite3")
    result = VoiceDelivery(owner_context(telegram), scope, journal)
    yield result
    journal.close()


@pytest.mark.parametrize("with_caption", [False, True])
@pytest.mark.asyncio
async def test_saved_edit_preserves_caption_entities_utf16_and_dedup(
    telegram, delivery, with_caption
):
    prefix = "до 😀 контакта" if with_caption else ""
    retained = (
        [tl.MessageEntityBold(0, 2), tl.MessageEntityMentionName(6, 8, DM)] if with_caption else []
    )
    telegram.voice(caption=prefix, entities=retained)
    result = await delivery.execute(payload())
    assert result == {"success": True, "mode": "edit"}

    (edit,) = telegram.edits
    separator = prefix + "\n\n" if with_caption else ""
    assert edit.message == separator + TRANSCRIPT
    assert edit.entities[-1] == tl.MessageEntityBlockquote(
        offset=utf16_len(separator),
        length=utf16_len(TRANSCRIPT),
        collapsed=True,
    )
    if with_caption:
        assert edit.entities[0] == retained[0]
        assert isinstance(edit.entities[1], tl.InputMessageEntityMentionName)
    assert telegram.messages[(OWNER, MID)].entities[:-1] == retained
    assert (await delivery.execute(payload()))["already_delivered"]
    assert telegram.sends == []


@pytest.mark.asyncio
async def test_edit_lost_ack_survives_actions_restart_without_double_quote(
    tmp_path, telegram, scope
):
    telegram.voice(caption="подпись 😀")
    telegram.lost_edit_ack = True
    path = tmp_path / "deliveries.sqlite3"
    journal = VoiceDeliveryJournal(path)
    first = VoiceDelivery(owner_context(telegram), scope, journal)
    assert (await first.execute(payload()))["error_code"] == "voice_telegram_unavailable"
    journal.close()

    journal = VoiceDeliveryJournal(path)
    try:
        retry = VoiceDelivery(owner_context(telegram), scope, journal)
        assert (await retry.execute(payload()))["mode"] == "edit"
        assert len(telegram.edits) == 1
        assert not telegram.sends
    finally:
        journal.close()


@pytest.mark.asyncio
async def test_saved_long_replies_are_silent_complete_and_keep_caption(telegram, delivery):
    note = telegram.voice(caption="исходная подпись")
    text = "Первый абзац 😀 с текстом.\n\n" * 230
    assert await delivery.execute(payload(transcript=text)) == {"success": True, "mode": "reply"}
    assert note.message == "исходная подпись"
    assert not telegram.edits
    assert len(telegram.sends) > 1
    assert any(request.message.endswith(WORD_JOINER) for request in telegram.sends)
    reassembled = "".join(
        request.message.removeprefix(WORD_JOINER).removesuffix(WORD_JOINER)
        for request in telegram.sends
    )
    assert reassembled == text
    assert len({request.random_id for request in telegram.sends}) == len(telegram.sends)
    for request in telegram.sends:
        assert request.silent and request.no_webpage and not request.clear_draft
        assert request.reply_to.reply_to_msg_id == MID
        assert request.entities == [quote(request.message)]
        assert utf16_len(request.message) <= 4096


@pytest.mark.asyncio
async def test_incoming_cross_session_fallback_and_reply_reconciliation(tmp_path, telegram, scope):
    telegram.voice(tl.PeerUser(DM), sender=DM)
    telegram.unresolved_dm = True
    telegram.lost_ack = True
    text = "a" * 5000
    path = tmp_path / "deliveries.sqlite3"
    journal = VoiceDeliveryJournal(path)
    first = VoiceDelivery(owner_context(telegram), scope, journal)
    assert not (await first.execute(payload(DM, transcript=text)))["success"]
    assert telegram.dialog_folders == [0, 1]
    assert len(telegram.sends) == 1
    journal.close()

    journal = VoiceDeliveryJournal(path)
    try:
        restarted = VoiceDelivery(owner_context(telegram), scope, journal)
        assert (await restarted.execute(payload(DM, transcript=text)))["success"]
        assert (await restarted.execute(payload(DM, transcript=text)))["already_delivered"]
        assert "".join(request.message for request in telegram.sends) == text
        assert len(telegram.sends) == 2
        assert not telegram.edits
    finally:
        journal.close()


@pytest.mark.asyncio
async def test_detached_reply_is_never_reported_as_delivered(telegram, delivery):
    telegram.voice(tl.PeerUser(DM), sender=DM)
    telegram.detach_reply = True
    result = await delivery.execute(payload(DM))
    assert result["error_code"] == "voice_reply_readback_mismatch"
    assert result["reconciliation_required"]


@pytest.mark.asyncio
async def test_measured_caption_override_falls_back_on_server_rejection(telegram, delivery):
    telegram.voice(caption="оригинал")
    telegram.limit = 16
    delivery.caption_override = 4096
    result = await delivery.execute(payload())
    assert result == {"success": True, "mode": "reply"}
    assert "".join(
        part.message.removeprefix(WORD_JOINER).removesuffix(WORD_JOINER)
        for part in telegram.sends
    ) == TRANSCRIPT
    assert telegram.messages[(OWNER, MID)].message == "оригинал"


@pytest.mark.parametrize("peer_class, ident", [(tl.PeerChat, BASIC), (tl.PeerChannel, MEGA)])
@pytest.mark.parametrize("members, eligible", [(5, True), (6, False), (None, False)])
@pytest.mark.asyncio
async def test_actions_live_group_boundary(
    telegram, delivery, peer_class, ident, members, eligible
):
    telegram.members = members
    msg = telegram.voice(peer_class(ident), sender=DM)
    result = await delivery.execute(payload(utils.get_peer_id(msg.peer_id)))
    assert result["success"] is eligible
    assert bool(telegram.sends) is eligible


@pytest.mark.asyncio
async def test_actions_rechecks_group_between_chunks(telegram, delivery):
    telegram.members_after_send = 6
    msg = telegram.voice(tl.PeerChannel(MEGA), sender=DM)
    result = await delivery.execute(payload(utils.get_peer_id(msg.peer_id), transcript="a" * 5000))
    assert result["error_code"] == "voice_outside_scope"
    assert len(telegram.sends) == 1


@pytest.mark.parametrize(
    "variant", ["channel", "bot", "ephemeral", "circle", "oversize", "wrong_doc"]
)
@pytest.mark.asyncio
async def test_actions_refuses_voice_outside_scope(telegram, delivery, variant):
    peer = {"channel": tl.PeerChannel(CHANNEL), "bot": tl.PeerUser(BOT)}.get(
        variant,
        tl.PeerUser(OWNER),
    )
    chat = utils.get_peer_id(peer)
    telegram.voice(
        peer,
        ttl=1 if variant == "ephemeral" else None,
        round=variant == "circle",
        size=30_000_000 if variant == "oversize" else len(AUDIO),
    )
    result = await delivery.execute(payload(chat, document=DOC + (variant == "wrong_doc")))
    assert result["success"] is False
    assert result["terminal"]
    assert telegram.edits == telegram.sends == []


@pytest.mark.parametrize(
    "error", [errors.FloodWaitError, errors.FloodPremiumWaitError, errors.SlowModeWaitError]
)
@pytest.mark.asyncio
async def test_known_wait_defers_then_delivers_one_reply(telegram, delivery, error):
    telegram.voice(tl.PeerUser(DM), sender=DM)
    telegram.fail_send_with = (error, 37)
    result = await delivery.execute(payload(DM))
    assert result == {"success": False, "error_code": "telegram_flood_wait", "retry_after_sec": 37}
    assert (await delivery.execute(payload(DM)))["success"]
    assert len(telegram.sends) == 1


@pytest.mark.asyncio
async def test_probe_only_blank_saved_and_restores_with_native_entities(telegram, delivery):
    telegram.voice()
    request = dict(payload(), operation="probe_caption", variant="emoji", count=2048)
    assert (await delivery.execute(request))["error_code"] == "voice_probe_disabled"
    delivery.scope = VoiceScope("saved_only", OWNER, delivery.scope.activation_epoch)
    delivery.probe_enabled = True
    limits = await delivery.execute({"operation": "get_limits", "account_id": OWNER})
    assert limits["caption_limit"] == limits["message_limit"] == 4096
    result = await delivery.execute(request)
    assert result["accepted"] and result["restored"] and result["utf16"] == 4096
    assert telegram.edits[0].entities[0] == quote("😀" * 2048)
    assert telegram.messages[(OWNER, MID)].message == ""
    assert telegram.messages[(OWNER, MID)].entities == []
    assert (await delivery.execute(dict(request, count=2049)))["accepted"] is False
    assert not (await delivery.execute(dict(request, chat_id=DM)))["success"]

    telegram.lost_edit_ack = True
    assert not (await delivery.execute(request))["success"]
    assert telegram.messages[(OWNER, MID)].message == ""
    assert not delivery.journal.probe(VoiceKey(OWNER, OWNER, MID, DOC))


def test_chunks_are_exact_at_unicode_boundaries():
    text = ("Я😀  word\n\n" * 750) + ("я" * 6000)
    for unit, measure in [
        ("codepoints", len),
        ("utf8", lambda value: len(value.encode("utf-8"))),
        ("utf16", utf16_len),
    ]:
        parts = chunk_text(text, 4096, unit)
        assert "".join(parts) == text
        assert max(map(measure, parts)) <= 4096
        replies = reply_chunks(text, 4096, unit)
        assert all(part == part.strip() for part in replies)
        assert max(map(measure, replies)) <= 4096
        assert "".join(
            part.removeprefix(WORD_JOINER).removesuffix(WORD_JOINER) for part in replies
        ) == text
    assert quote("😀", "перед 😀\n\n").offset == 10


@pytest.mark.asyncio
async def test_read_only_emits_new_voice_after_epoch_and_caches_group_checks(
    tmp_path, telegram, scope
):
    reader = VoiceReader(scope, tmp_path / "audio")
    socket = SimpleNamespace(append=AsyncMock())
    await reader.observe(telegram.as_event(telegram.voice(edited=True)), telegram, socket)
    await reader.observe(
        telegram.as_event(
            telegram.voice(
                date=datetime.fromtimestamp(scope.activation_epoch, timezone.utc),
            )
        ),
        telegram,
        socket,
    )
    await reader.observe(telegram.as_event(telegram.voice(tl.PeerUser(BOT))), telegram, socket)
    await reader.observe(
        telegram.as_event(telegram.voice(tl.PeerChannel(CHANNEL))), telegram, socket
    )
    await reader.observe(telegram.as_event(telegram.voice(ttl=1)), telegram, socket)
    socket.append.assert_not_awaited()

    first = telegram.voice(tl.PeerChat(BASIC), sender=DM, caption="a private caption")
    second = telegram.voice(tl.PeerChat(BASIC), mid=MID + 1, sender=OWNER, out=True)
    for note in (first, second):
        await reader.observe(telegram.as_event(note), telegram, socket)

    assert len([r for r in telegram.raw if isinstance(r, rpc.messages.GetFullChatRequest)]) == 1
    events = [entry.args[0] for entry in socket.append.await_args_list]
    assert events[0]["peer_kind"] == "chat"
    assert events[0]["has_caption"] and not events[0]["outgoing"]
    assert events[1]["outgoing"]
    assert "a private caption" not in repr(events)

    telegram.members = 6
    reader._group_sizes.clear()
    await reader.observe(telegram.as_event(first), telegram, socket)
    telegram.members = None
    await reader.observe(telegram.as_event(telegram.voice(tl.PeerChannel(MEGA))), telegram, socket)
    assert socket.append.await_count == 2


@pytest.mark.asyncio
async def test_read_audio_spool_private_exact_and_cleans_partial(tmp_path, telegram, scope):
    note = telegram.voice()
    reader = VoiceReader(scope, tmp_path / "audio")
    result = await reader.download_result(telegram, OWNER, OWNER, MID, DOC)
    path = reader.spool_dir / result["spool_file"]
    assert path.read_bytes() == AUDIO
    assert path.stat().st_mode & 0o777 == 0o600
    assert reader.spool_dir.stat().st_mode & 0o777 == 0o700
    assert telegram.stream.closed
    assert (await reader.download_result(telegram, OWNER, OWNER, MID, DOC + 1))["terminal"]
    path.unlink()

    note.media.document.size += 1
    assert (await reader.download_result(telegram, OWNER, OWNER, MID, DOC))["terminal"]
    assert not list(reader.spool_dir.iterdir())


@pytest.mark.asyncio
async def test_spool_binding_and_checkpoint_survive_voice_opt_in(tmp_path, telegram, scope):
    path = tmp_path / "events.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.execute("INSERT INTO meta VALUES ('binding', ?)", (f"[{OWNER}, [{WATCH}]]",))
    spool = EventSpool(path, OWNER, {WATCH}, allow_voice_messages=True)
    try:
        spool.seed(WATCH, 300)
        reader = VoiceReader(scope, tmp_path / "audio")
        event = telegram.as_event(telegram.voice(caption="private"))
        capture = SimpleNamespace(append=AsyncMock())
        await reader.observe(event, telegram, capture)
        value = capture.append.await_args.args[0]
        assert spool.append(dict(value, caption="must not enter spool"))
        assert not spool.append(dict(value, has_caption=False))
        assert "caption" not in spool.read(0)["events"][0]
        assert spool.checkpoint(WATCH) == 300
        assert spool.checkpoint(OWNER) is None
        stream = spool.stream_id
    finally:
        spool.close()

    original = EventSpool(path, OWNER, {WATCH})
    try:
        assert original.stream_id == stream
        assert not original.append(value)
        assert original.checkpoint(WATCH) == 300
    finally:
        original.close()


@pytest.mark.asyncio
async def test_hah103_handlers_are_registered_alongside_new_message_only(
    tmp_path, monkeypatch, telegram, scope
):
    client = SimpleNamespace(
        get_me=telegram.get_me,
        catch_up=AsyncMock(),
        add_event_handler=lambda cb, ev: handlers.append((cb, ev)),
    )
    handlers = []
    hub = mcp_read_events.ReadEventHub(
        owner_context(client),
        tmp_path / "events.sock",
        OWNER,
        {WATCH},
        voice=VoiceReader(scope, tmp_path / "audio"),
    )

    async def direct(method, *args, **kwargs):
        return await method(*args)

    monkeypatch.setattr(mcp_read_events, "safe_call", direct)
    monkeypatch.setattr(hub, "_reconcile_channel", AsyncMock())
    await hub._sync(client, catch_up=False)
    assert [cb.__name__ for cb, _ in handlers] == [
        "_on_reaction",
        "_on_channel_message",
        "_on_voice_message",
    ]
    assert type(handlers[-1][1]).__name__ == "NewMessage"
    client.catch_up.assert_awaited_once()


@pytest.mark.asyncio
async def test_actions_tool_list_has_no_voice_delivery_route():
    names = {tool.name for tool in await mcp_server_actions.mcp.list_tools()}
    assert {"tg_send_message", "tg_get_actions_policy"} <= names
    assert {
        "deliver_voice_transcript",
        "tg_deliver_voice_transcript",
        "tg_probe_caption",
        "tg_disconnect_business",
    }.isdisjoint(names)


@pytest.mark.asyncio
async def test_business_disconnect_exact_bot_and_readback(telegram):
    telegram.bot_connection = [
        tl.ConnectedBot(
            BOT, tl.BusinessBotRecipients(users=[DM]), tl.BusinessBotRights(reply=True)
        ),
    ]
    assert (await business_operation(telegram, BOT))["recall_business_connected"]
    assert not (await business_operation(telegram, DM, disconnect=True))["disconnected"]
    assert not any(isinstance(r, rpc.account.UpdateConnectedBotRequest) for r in telegram.raw)
    assert await business_operation(telegram, BOT, disconnect=True) == {
        "success": True,
        "recall_business_connected": False,
        "disconnected": True,
    }
    assert not (await business_operation(telegram, BOT))["recall_business_connected"]
    updates = [
        rpc_obj
        for rpc_obj in telegram.raw
        if isinstance(rpc_obj, rpc.account.UpdateConnectedBotRequest)
    ]
    assert updates[0].recipients.users == [tl.InputUser(DM, 200)]


@pytest.mark.asyncio
async def test_worker_end_to_end_survives_tunnel_loss_and_does_not_block_dispatcher(
    tmp_path,
    telegram,
    scope,
    delivery,
    monkeypatch,
    caplog,
):
    import tganalytics.voice_worker as worker_module

    voice_reader = VoiceReader(scope, tmp_path / "audio")
    notes = EventSpool(
        tmp_path / "events.sqlite3",
        OWNER,
        {WATCH},
        include_owner_outgoing=True,
        allow_voice_messages=True,
        allow_dm_reactions=True,
    )
    stream = EventSocket(notes)
    events = tmp_path / "e.sock"
    server = await stream.start(events)
    await stream.set_ready(True)
    actions = tmp_path / "v.sock"
    queue_path = tmp_path / "worker.sqlite3"
    queue = VoiceQueue(queue_path, scope)
    posted = asyncio.Event()
    release = asyncio.Event()
    failure = True
    posted_attempts = 0

    async def asr(request):
        nonlocal posted_attempts
        assert request.url.host == "127.0.0.1" and request.url.port == 18178
        if request.method == "GET":
            assert request.url.path == "/health"
            return httpx.Response(200, json=ASR_HEALTH)
        assert request.url.path == "/v1/audio/transcriptions"
        body = await request.aread()
        assert AUDIO in body and b'filename="voice.ogg"' in body
        assert b'name="language"\r\n\r\nru' in body
        posted_attempts += 1
        posted.set()
        await release.wait()
        if failure:
            raise httpx.ConnectError("private diagnostic: " + TRANSCRIPT)
        return httpx.Response(200, json={"text": TRANSCRIPT})

    @asynccontextmanager
    async def local_mcp(url):
        assert url == "http://127.0.0.1:18792/mcp"
        yield object()

    async def read_call(_session, name, **args):
        assert name == "tg_download_voice_audio"
        return await mcp_server_read.tg_download_voice_audio(**args)

    monkeypatch.setattr(mcp_server_read, "ctx", owner_context(telegram))
    monkeypatch.setattr(
        mcp_server_read.mcp, "event_hub", SimpleNamespace(voice=voice_reader, socket=stream)
    )
    monkeypatch.setattr(worker_module, "tool_session", local_mcp)
    monkeypatch.setattr(worker_module, "call", read_call)
    read_url = "http://127.0.0.1:18792/mcp"

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(asr)
        ) as http, VoiceDeliverySocket(actions, delivery).run():
            assert actions.stat().st_mode & 0o777 == 0o600
            assert not (await voice_request(actions, **dict(payload(), account_id=OWNER + 1)))[
                "success"
            ]
            worker = VoiceWorker(queue, events, read_url, actions, voice_reader.spool_dir, http)
            with Registry(tmp_path / "dispatcher", TelegramScope(OWNER, WATCH)) as registry:
                dispatcher = Dispatcher(registry, None, socket=str(events), read_url=read_url)
                await asyncio.wait_for(dispatcher.receive(timeout=0), 1)
                await asyncio.wait_for(worker.receive(timeout=0), 1)
                source = telegram.voice(tl.PeerUser(DM), sender=DM)
                await voice_reader.observe(telegram.as_event(source), telegram, stream)
                await asyncio.wait_for(worker.receive(timeout=0), 1)
                processing = asyncio.create_task(worker.process_next())
                try:
                    await asyncio.wait_for(posted.wait(), 1)
                    assert len(list(voice_reader.spool_dir.glob("*.ogg"))) == 1
                    await stream.append(
                        {
                            "kind": "channel_owner_reply",
                            "chat_id": WATCH,
                            "message_id": 1100,
                            "reply_to_message_id": 1000,
                            "sender_id": OWNER,
                            "outgoing": True,
                        }
                    )
                    await stream.append(
                        {
                            "kind": "owner_reaction",
                            "chat_id": DM,
                            "message_id": 101,
                            "reactor_id": OWNER,
                            "emoji": "👾",
                            "outgoing": False,
                            "reaction_date": now().isoformat(),
                        }
                    )
                    await asyncio.wait_for(dispatcher.receive(timeout=0), 1)
                    kinds = {
                        row[0] for row in registry.db.execute("SELECT kind FROM dispatched_events")
                    }
                    assert kinds == {"channel_owner_reply", "owner_reaction"}
                    assert not processing.done()
                finally:
                    release.set()
                    await asyncio.wait_for(processing, 1)

            row = queue.db.execute("SELECT * FROM jobs").fetchone()
            assert row["state"] == "pending" and row["detail"] == "voice_asr_unavailable"
            assert row["available_at"] > time.time()
            assert not list(voice_reader.spool_dir.iterdir())
            assert not telegram.sends
            assert TRANSCRIPT not in caplog.text
            saved_cursor = queue.cursor()
            queue.close()

            failure = False
            queue = VoiceQueue(queue_path, scope)
            assert queue.cursor() == saved_cursor
            worker = VoiceWorker(queue, events, read_url, actions, voice_reader.spool_dir, http)
            with queue.db:
                queue.db.execute("UPDATE jobs SET available_at=0")
            assert await worker.process_next()
            row = queue.db.execute("SELECT * FROM jobs").fetchone()
            assert row["state"] == "done" and row["transcript"] is None
            assert posted_attempts == 2
            assert len(telegram.sends) == 1 and telegram.sends[0].message == TRANSCRIPT
            await worker.receive(timeout=0)
            await voice_reader.observe(telegram.as_event(source), telegram, stream)
            await worker.receive(timeout=0)
            assert not await worker.process_next()
            assert len(telegram.sends) == 1
            assert not list(voice_reader.spool_dir.iterdir())
    finally:
        server.close()
        await server.wait_closed()
        queue.close()
        notes.close()


@pytest.mark.asyncio
async def test_restart_does_not_resend_uncertain_reply_without_readback(telegram, delivery):
    import mcp_voice_delivery

    telegram.voice(tl.PeerUser(DM), sender=DM)
    telegram.lost_ack = True
    assert not (await delivery.execute(payload(DM)))["success"]
    # Model a successful send removed before the restart could verify it.
    del telegram.messages[(DM, MID + 1)]
    assert not (await delivery.execute(payload(DM)))["success"]
    assert len(telegram.sends) == 1
    delivery.journal.db.execute(
        "UPDATE chunks SET attempted_at=?",
        (time.time() - mcp_voice_delivery.RETRY_WINDOW_SEC - 1,),
    )
    result = await delivery.execute(payload(DM))
    assert result["reconciliation_required"]
    assert (await delivery.execute(payload(DM)))["error_code"] == "voice_reply_outcome_unknown"
    assert len(telegram.sends) == 1


@pytest.mark.asyncio
async def test_worker_reuses_durable_transcript_after_actions_socket_returns(
    tmp_path,
    telegram,
    scope,
    delivery,
    monkeypatch,
):
    import tganalytics.voice_worker as worker_module

    telegram.voice()
    queue_path = tmp_path / "worker.sqlite3"
    spool = tmp_path / "audio"
    actions = tmp_path / "v.sock"
    queue = VoiceQueue(queue_path, scope)
    queue.ingest(
        "stream",
        1,
        [
            {
                "kind": "voice_message",
                "chat_id": OWNER,
                "message_id": MID,
                "document_id": DOC,
                "date_epoch": scope.activation_epoch + 1,
            }
        ],
    )
    reader = VoiceReader(scope, spool)
    read_calls = 0

    @asynccontextmanager
    async def mock_session(_url):
        yield object()

    async def download(_session, _name, **kwargs):
        nonlocal read_calls
        read_calls += 1
        return await reader.download_result(
            telegram,
            kwargs["expected_account_id"],
            kwargs["chat_id"],
            kwargs["message_id"],
            kwargs["expected_document_id"],
        )

    def asr(request):
        return httpx.Response(
            200, json=ASR_HEALTH if request.method == "GET" else {"text": TRANSCRIPT}
        )

    monkeypatch.setattr(worker_module, "tool_session", mock_session)
    monkeypatch.setattr(worker_module, "call", download)
    async with httpx.AsyncClient(transport=httpx.MockTransport(asr)) as http:
        first = VoiceWorker(queue, tmp_path / "e.sock", "read", actions, spool, http)
        assert await first.process_next()
        assert queue.db.execute("SELECT transcript FROM jobs").fetchone()[0] == TRANSCRIPT
        queue.close()
        queue = VoiceQueue(queue_path, scope)
        try:
            with queue.db:
                queue.db.execute("UPDATE jobs SET available_at=0")
            async with VoiceDeliverySocket(actions, delivery).run():
                restarted = VoiceWorker(queue, tmp_path / "e.sock", "read", actions, spool, http)
                assert await restarted.process_next()
                assert not await restarted.process_next()
        finally:
            queue.close()
    assert read_calls == 1
    assert len(telegram.edits) == 1
    assert not list(spool.iterdir())


@pytest.mark.asyncio
async def test_voice_context_refuses_to_connect_when_existing_auth_is_missing(
    tmp_path, monkeypatch
):
    import mcp_server_common

    # A fixture path, with the Telethon client factory replaced before use.
    marker = tmp_path / "existing-file"
    marker.touch()
    monkeypatch.setenv("TG_SESSION_PATH", str(marker))
    monkeypatch.setenv("TG_SESSION_PATH_CONFLICT_MODE", "off")
    client = SimpleNamespace(session=SimpleNamespace(auth_key=None), connect=AsyncMock())
    create = AsyncMock()
    monkeypatch.setattr(mcp_server_common, "get_client_for_session", lambda _: client)
    ctx = mcp_server_common.MCPServerContext(
        allow_session_switch=False,
        server_profile="actions",
        require_existing_auth=True,
    )
    monkeypatch.setattr(ctx, "_connect_client", create)
    with pytest.raises(RuntimeError, match="Existing Telegram authorization required"):
        await ctx.get_manager()
    create.assert_not_awaited()
    client.connect.assert_not_awaited()


@pytest.mark.asyncio
async def test_sensitive_telegram_errors_preserve_type_without_logging_content(monkeypatch, caplog):
    from tganalytics.infra import limiter

    rate = SimpleNamespace(
        check_circuit_breaker=AsyncMock(),
        acquire=AsyncMock(return_value=True),
        increment_api_counter=AsyncMock(),
        increment_flood_counter=AsyncMock(),
    )
    monkeypatch.setattr(limiter, "get_rate_limiter", lambda: rate)

    async def failing():
        raise ValueError(TRANSCRIPT)

    with pytest.raises(ValueError):
        await voice_telegram.voice_safe_call(failing)
    assert "ValueError" in caplog.text
    assert TRANSCRIPT not in caplog.text

    async def flood():
        raise errors.FloodPremiumWaitError(request=None, capture=17)

    with pytest.raises(errors.FloodPremiumWaitError):
        await voice_telegram.voice_safe_call(flood)
    rate.increment_flood_counter.assert_awaited_once_with(17)


@pytest.mark.asyncio
async def test_voice_socket_never_unlinks_a_live_server(tmp_path, delivery):
    path = tmp_path / "v.sock"
    async with VoiceDeliverySocket(path, delivery).run():
        with pytest.raises(ValueError, match="already serving"):
            async with VoiceDeliverySocket(path, delivery).run():
                raise AssertionError("second socket claimed a live path")
        assert path.is_socket()
    assert not path.exists()
