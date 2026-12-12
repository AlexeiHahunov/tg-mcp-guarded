"""Scoped Telegram reads shared by the existing READ and ACTIONS sessions."""

from __future__ import annotations

import os
from pathlib import Path

from telethon import errors, functions as rpc, types as tl, utils

from tganalytics.domain.voice_protocol import voice_document
from tganalytics.infra.limiter import CircuitBreakerOpenError, safe_call
from tganalytics.infra.voice_ipc import VoiceRejected

CATCH_UP_SECONDS = 900
WAIT_ERRORS = (errors.FloodWaitError, errors.FloodPremiumWaitError, errors.SlowModeWaitError)
SOURCE_UNAVAILABLE = (
    errors.ChannelPrivateError,
    errors.UserIdInvalidError,
    errors.PeerIdInvalidError,
    errors.ChatIdInvalidError,
    errors.MessageIdInvalidError,
)


def require_voice_session(role):
    """Use only the configured, existing session for this process."""
    broker = role == "actions" and os.environ.get("TG_CALL_BROKER_ENABLED") == "1"
    expected = "owner_actions.session" if role == "actions" else "owner_ro.session"
    session = Path(os.environ.get("TG_SESSION_PATH", "")).expanduser()
    if (
        os.environ.get("TG_SESSION_RUNTIME_MODE") != "direct"
        or os.environ.get("TG_SESSION_LOCK_MODE") != "exclusive"
        or os.environ.get("TG_GLOBAL_RPS_MODE", "shared") != "shared"
        or os.environ.get("TG_ALLOW_SESSION_SWITCH", "0") != "0"
        or os.environ.get("TG_RECEIVE_UPDATES", "0") != ("1" if role == "read" or broker else "0")
        or not session.is_absolute()
        or session.name != expected
        or session.resolve().name != expected
        or not session.is_file()
    ):
        raise ValueError(f"voice {role} requires its existing direct, exclusively locked session")
    return session


async def voice_safe_call(method, *args, **kwargs):
    return await safe_call(
        method,
        *args,
        operation_type="api",
        max_retries=0,
        redact_errors=True,
        flood_wait_errors=WAIT_ERRORS,
        **kwargs,
    )


async def owner_client(ctx, account_id):
    await ctx.get_manager()
    me = await voice_safe_call(ctx.client.get_me)
    if not isinstance(me, tl.User) or not me.is_self or me.bot or me.id != account_id:
        raise VoiceRejected("voice_account_mismatch")
    return ctx.client, me


async def input_peer(client, chat_id, account_id):
    if chat_id == account_id:
        return tl.InputPeerSelf()
    bare_id, peer_type = utils.resolve_id(chat_id)
    if peer_type is tl.PeerChat:
        return tl.InputPeerChat(bare_id)

    peer = peer_type(bare_id)
    # Access hashes are session-bound. Resolve on this client only.
    for folder in (None, 0, 1):
        try:
            if folder is not None:
                await voice_safe_call(client.get_dialogs, folder=folder, limit=50)
            entity = await voice_safe_call(client.get_input_entity, peer)
        except (ValueError, errors.PeerIdInvalidError):
            continue
        if isinstance(entity, (tl.InputPeerUser, tl.InputPeerChannel)) and (
            utils.get_peer_id(entity) == chat_id
        ):
            return entity
        break
    raise VoiceRejected("voice_peer_unresolved")


def human_peer(entity, chat_id):
    return (
        isinstance(entity, tl.User)
        and entity.id == chat_id
        and not (entity.bot or entity.deleted or entity.is_self or entity.min)
    )


def megagroup(entity):
    return (
        isinstance(entity, tl.Channel)
        and entity.megagroup
        and not (entity.broadcast or entity.gigagroup or entity.left)
    )


def can_send(chat):
    if (
        isinstance(chat, tl.Channel)
        and chat.banned_rights
        and (chat.banned_rights.send_messages or chat.banned_rights.send_plain)
    ):
        return False
    rights = chat.default_banned_rights
    return bool(
        chat.creator
        or chat.admin_rights
        or not rights
        or not (rights.send_messages or rights.send_plain)
    )


async def group_count(client, peer, account_id, *, sending=False):
    if isinstance(peer, tl.InputPeerChat):
        result = await voice_safe_call(
            client, rpc.messages.GetFullChatRequest(chat_id=peer.chat_id)
        )
        chat = next(
            (
                item
                for item in result.chats
                if isinstance(item, tl.Chat) and item.id == peer.chat_id
            ),
            None,
        )
        full = result.full_chat
        if (
            not chat
            or chat.left
            or chat.deactivated
            or chat.migrated_to
            or not isinstance(full, tl.ChatFull)
            or full.id != peer.chat_id
            or not isinstance(full.participants, tl.ChatParticipants)
        ):
            return None
        members = {member.user_id for member in full.participants.participants}
        if account_id not in members:
            return None
        count = len(members)
    elif isinstance(peer, tl.InputPeerChannel):
        result = await voice_safe_call(
            client,
            rpc.channels.GetFullChannelRequest(
                channel=tl.InputChannel(peer.channel_id, peer.access_hash),
            ),
        )
        chat = next(
            (
                item
                for item in result.chats
                if isinstance(item, tl.Channel) and item.id == peer.channel_id
            ),
            None,
        )
        full = result.full_chat
        if (
            not megagroup(chat)
            or not isinstance(full, tl.ChannelFull)
            or full.id != peer.channel_id
        ):
            return None
        count = full.participants_count
    else:
        return None
    if sending and not can_send(chat):
        return None
    return count if type(count) is int and 1 <= count <= 5 else None


async def eligible_peer(client, peer, key, *, sending=False):
    if isinstance(peer, tl.InputPeerSelf):
        return key.chat_id == key.account_id
    if isinstance(peer, tl.InputPeerUser):
        return human_peer(await voice_safe_call(client.get_entity, peer), key.chat_id)
    return await group_count(client, peer, key.account_id, sending=sending) is not None


def message_epoch(message):
    return int(message.date.timestamp()) if getattr(message, "date", None) is not None else 0


async def exact_source(client, peer, key, scope):
    try:
        source = await voice_safe_call(client.get_messages, peer, ids=key.source_message_id)
    except SOURCE_UNAVAILABLE:
        raise VoiceRejected("voice_source_unavailable") from None
    doc = voice_document(source)
    if (
        doc is None
        or doc.id != key.document_id
        or source.id != key.source_message_id
        or not source.peer_id
        or utils.get_peer_id(source.peer_id) != key.chat_id
        or message_epoch(source) <= scope.activation_epoch
    ):
        raise VoiceRejected("voice_source_unavailable")
    return source, doc


def voice_failure(exc):
    if isinstance(exc, VoiceRejected):
        return {"success": False, "error_code": str(exc), "terminal": True}
    if isinstance(exc, SOURCE_UNAVAILABLE):
        return {"success": False, "error_code": "voice_source_unavailable", "terminal": True}
    if isinstance(exc, (*WAIT_ERRORS, CircuitBreakerOpenError)):
        seconds = exc.seconds_remaining if isinstance(exc, CircuitBreakerOpenError) else exc.seconds
        return {
            "success": False,
            "error_code": "telegram_flood_wait",
            "retry_after_sec": max(1, int(seconds)),
        }
    return {"success": False, "error_code": "voice_telegram_unavailable"}
