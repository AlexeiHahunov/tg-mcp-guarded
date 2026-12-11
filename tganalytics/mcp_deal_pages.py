"""Bounded owner-account reads for event ingestion and exact Telegram read-back."""
from __future__ import annotations

from datetime import datetime
from hashlib import sha256

from telethon import utils
from telethon.errors import FloodWaitError, UsernameInvalidError, UsernameNotOccupiedError
from telethon.tl.functions.messages import GetPinnedDialogsRequest
from telethon.tl.types import (
    Channel, Chat, Document, Message, PeerUser, User,
)

from tganalytics.domain.groups import _safe_api_call


class ReadBlocked(Exception):
    """A stable, content-free reason the requested read did not complete."""


async def account_client(ctx, account_id):
    if type(account_id) is not int or account_id <= 0:
        raise ReadBlocked("expected_account_required")
    client = (await ctx.get_manager()).client
    me = await _safe_api_call(client.get_me, max_retries=0)
    if not isinstance(me, User) or me.id != account_id or me.bot:
        raise ReadBlocked("telegram_account_mismatch")
    return client


def peer_kind(entity):
    if isinstance(entity, User):
        if entity.bot or entity.is_self or entity.deleted:
            return "excluded"
        return "direct"
    if isinstance(entity, Chat) and not entity.migrated_to:
        return "group"
    if isinstance(entity, Channel) and (entity.megagroup or getattr(entity, "gigagroup", False)):
        return "group"
    return "excluded"


async def resolve_peer(client, peer_id, account_id, *, kinds=("direct", "group"), username_hint=None):
    if type(peer_id) is not int or not peer_id or peer_id == account_id:
        raise ReadBlocked("exact_telegram_peer_required")
    try:
        entity = await _safe_api_call(client.get_entity, peer_id, max_retries=0)
    except ValueError:
        if username_hint is None:
            raise
        try:
            entity = await _safe_api_call(client.get_entity, username_hint, max_retries=0)
        except (ValueError, UsernameInvalidError, UsernameNotOccupiedError):
            raise ReadBlocked("telegram_peer_unavailable") from None
    if utils.get_peer_id(entity) != peer_id or peer_kind(entity) not in kinds:
        raise ReadBlocked("telegram_peer_unavailable")
    return entity


def _limit(limit):
    if type(limit) is not int or not 1 <= limit <= 50:
        raise ReadBlocked("page_limit_out_of_range")
    return limit


def _date(value):
    return value.isoformat() if value is not None else None


def _dialog(entity, peer_id, message, *, pinned):
    return {"peer_id": peer_id, "kind": peer_kind(entity), "pinned": pinned,
            "top_message_id": getattr(message, "id", None),
            "top_message_at": _date(getattr(message, "date", None))}


async def dialogs_page(ctx, account, folder, cursor, limit):
    limit = _limit(limit)
    if type(folder) is not int or folder not in {0, 1}:
        raise ReadBlocked("invalid_dialog_folder")
    client = await account_client(ctx, account)
    pinned, offsets = [], {}
    if cursor is None:
        result = await _safe_api_call(client, GetPinnedDialogsRequest(folder_id=folder), max_retries=0)
        entities = {utils.get_peer_id(e): e for e in [*result.users, *result.chats]}
        messages = {(utils.get_peer_id(m.peer_id), m.id): m for m in result.messages
                    if getattr(m, "peer_id", None) is not None}
        for dialog in result.dialogs:
            if not getattr(dialog, "pinned", False):
                continue
            peer = utils.get_peer_id(dialog.peer)
            if peer in entities:
                pinned.append(_dialog(entities[peer], peer,
                                      messages.get((peer, dialog.top_message)), pinned=True))
    else:
        try:
            actor, previous_folder, peer, top, date = cursor
            offset_date = datetime.fromisoformat(date)
            if (actor != account or previous_folder != folder or type(peer) is not int
                    or type(top) is not int or top <= 0 or offset_date.tzinfo is None):
                raise ValueError
        except (TypeError, ValueError):
            raise ReadBlocked("invalid_dialog_cursor") from None
        offset_peer = await _safe_api_call(client.get_input_entity, peer, max_retries=0)
        if utils.get_peer_id(offset_peer) != peer:
            raise ReadBlocked("dialog_cursor_peer_mismatch")
        offsets = dict(offset_peer=offset_peer, offset_id=top, offset_date=offset_date)
    dialogs = list(await _safe_api_call(client.get_dialogs, folder=folder, ignore_pinned=True,
                                           limit=limit + 1, max_retries=0, **offsets))
    next_cursor = None
    if len(dialogs) > limit:
        last = dialogs[limit - 1]
        if last.message is None or last.message.date is None:
            raise ReadBlocked("dialog_cursor_head_unavailable")
        next_cursor = [account, folder, last.id, last.message.id, _date(last.message.date)]
        if next_cursor == cursor:
            raise ReadBlocked("dialog_cursor_stalled")
    rows = [_dialog(d.entity, d.id, d.message, pinned=False) for d in dialogs[:limit]]
    return {"success": True, "account_id": account, "folder": folder,
            "dialogs": rows, "pinned": pinned, "next_cursor": next_cursor}


def message_record(message, peer_id=None):
    """Keep provenance, omitting access hashes, buttons and forward identities."""
    if not isinstance(message, Message) or utils.get_peer_id(message.peer_id) != peer_id:
        raise ReadBlocked("telegram_message_peer_mismatch")
    reply = message.reply_to
    reply_peer = getattr(reply, "reply_to_peer_id", None)
    forwarded = message.fwd_from is not None
    doc = message.document
    unsupported = (getattr(message, "rich_message", None) is not None
                   or type(message.media).__name__ == "MessageMediaUnsupported")
    return {"id": message.id, "peer_id": peer_id, "from_id": message.sender_id,
            "out": bool(message.out), "date": _date(message.date),
            "edit_date": _date(message.edit_date), "text": message.message or "",
            "reply_to_msg_id": getattr(reply, "reply_to_msg_id", None),
            "reply_to_peer_id": utils.get_peer_id(reply_peer) if reply_peer else None,
            "forwarded": forwarded, "content_complete": not unsupported,
            "has_media": message.media is not None,
            "document_size": doc.size if isinstance(doc, Document) else None,
            "document_id": doc.id if isinstance(doc, Document) else None}


async def history_page(ctx, account, peer, before, limit):
    limit = _limit(limit)
    if type(before) is not int or before < 0:
        raise ReadBlocked("invalid_history_cursor")
    client = await account_client(ctx, account)
    entity = await resolve_peer(client, peer, account)
    rows = list(await _safe_api_call(client.get_messages, entity, offset_id=before,
                                          limit=limit + 1, max_retries=0))
    ids = [row.id for row in rows]
    if ids != sorted(set(ids), reverse=True) or (before and ids and ids[0] >= before):
        raise ReadBlocked("invalid_history_order")
    messages = [message_record(row, peer) for row in rows[:limit] if isinstance(row, Message)]
    return {"success": True, "account_id": account, "peer_id": peer,
            "messages": messages, "next_cursor": ids[limit - 1] if len(rows) > limit else None}


async def messages_by_id(ctx, account, peer, ids):
    if (not 1 <= len(ids) <= 50 or len(set(ids)) != len(ids)
            or any(type(mid) is not int or mid <= 0 for mid in ids)):
        raise ReadBlocked("invalid_message_ids")
    client = await account_client(ctx, account)
    entity = await resolve_peer(client, peer, account)
    rows = list(await _safe_api_call(client.get_messages, entity, ids=ids, max_retries=0))
    if len(rows) != len(ids):
        raise ReadBlocked("incomplete_message_lookup")
    messages = []
    for mid, row in zip(ids, rows, strict=True):
        if row is None:
            messages.append({"id": mid, "status": "not_visible"})
        elif row.id == mid and isinstance(row, Message):
            messages.append({**message_record(row, peer), "status": "visible"})
        else:
            raise ReadBlocked("telegram_message_id_mismatch")
    return {"success": True, "account_id": account, "peer_id": peer, "messages": messages}


async def document_digest(ctx, account, peer, mid, expected_size):
    if (type(mid) is not int or mid <= 0 or type(expected_size) is not int
            or not 0 < expected_size <= 20 * 1024 * 1024):
        raise ReadBlocked("document_size_or_id_out_of_range")
    client = await account_client(ctx, account)
    entity = await resolve_peer(client, peer, account, kinds=("direct",))
    message = await _safe_api_call(client.get_messages, entity, ids=mid, max_retries=0)
    if (message is None or message.id != mid or not isinstance(message.peer_id, PeerUser)
            or message.peer_id.user_id != peer or message.sender_id != account or not message.out
            or not isinstance(message.document, Document) or message.document.size != expected_size):
        raise ReadBlocked("document_readback_unverified")
    data = await _safe_api_call(client.download_media, message, file=bytes, max_retries=0)
    if not isinstance(data, bytes) or len(data) != expected_size:
        raise ReadBlocked("document_readback_incomplete")
    return {"success": True, "account_id": account, "peer_id": peer,
            "message_id": mid, "sha256": sha256(data).hexdigest(), "size": len(data)}


async def _guarded(fn, *args):
    try:
        return await fn(*args)
    except ReadBlocked as exc:
        return {"success": False, "error_code": str(exc)}
    except FloodWaitError as exc:
        return {"success": False, "error_code": "telegram_flood_wait", "retry_after_sec": exc.seconds}
    except Exception:
        return {"success": False, "error_code": "telegram_read_unavailable"}


def register_read(mcp, ctx):
    read_only = {"readOnlyHint": True}

    @mcp.tool(annotations=read_only)
    async def tg_get_deal_dialogs_page(expected_account_id: int, folder: int = 0,
                                       cursor: list | None = None, limit: int = 50) -> dict:
        """Read one dialog page; folders 0 (inbox) and 1 (archive) are separate."""
        return await _guarded(dialogs_page, ctx, expected_account_id, folder, cursor, limit)

    @mcp.tool(annotations=read_only)
    async def tg_get_deal_history_page(expected_account_id: int, peer_id: int,
                                       before_id: int = 0, limit: int = 50) -> dict:
        """Read one descending dialog history page with an exclusive cursor."""
        return await _guarded(history_page, ctx, expected_account_id, peer_id, before_id, limit)

    @mcp.tool(annotations=read_only)
    async def tg_get_deal_messages_by_id(expected_account_id: int, peer_id: int,
                                         message_ids: list[int]) -> dict:
        """Read exact revisions; a successful missing slot is distinct from an RPC error."""
        return await _guarded(messages_by_id, ctx, expected_account_id, peer_id, message_ids)

    @mcp.tool(annotations=read_only)
    async def tg_get_deal_document_digest(expected_account_id: int, peer_id: int,
                                          message_id: int, expected_size: int) -> dict:
        """Hash the exact outgoing private document without persisting or returning its bytes."""
        return await _guarded(document_digest, ctx, expected_account_id, peer_id, message_id,
                              expected_size)
