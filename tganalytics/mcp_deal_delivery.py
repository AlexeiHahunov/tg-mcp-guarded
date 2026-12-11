"""Guarded direct deliveries with a durable operation ID and transport receipt."""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import os
from pathlib import Path
import sqlite3
import stat
from uuid import UUID

from telethon.tl.functions.users import GetFullUserRequest

from mcp_deal_pages import ReadBlocked, account_client, message_record, resolve_peer
from tganalytics.domain.groups import _safe_api_call


def _spool_file(path_text, expected_digest, max_bytes):
    root_text = os.environ.get("TG_ACTIONS_DEAL_FILE_ROOT")
    if not root_text:
        raise ReadBlocked("telegram_private_file_spool_required")
    try:
        root = Path(root_text).resolve(strict=True)
        path = Path(path_text)
        if (not root.is_dir() or root.stat().st_uid != os.getuid()
                or root.stat().st_mode & 0o077 or root not in path.parents
                or path != path.resolve(strict=True)):
            raise ReadBlocked("telegram_private_file_spool_required")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as file:
            info = os.fstat(file.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077 or not 0 < info.st_size <= max_bytes):
                raise ReadBlocked("telegram_file_size_or_permissions")
            data = file.read(max_bytes + 1)
    except OSError:
        raise ReadBlocked("telegram_private_file_unavailable") from None
    if len(data) != info.st_size or sha256(data).hexdigest() != expected_digest:
        raise ReadBlocked("telegram_file_digest_mismatch")
    stream = BytesIO(data)
    stream.name = path.name
    return stream


def _journal(api):
    path = api["APPROVAL_FILE"].with_name("deal-deliveries.sqlite3")
    # The existing approvals directory is local to ActionMCP. Keep the new receipt file private.
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077):
            raise ReadBlocked("telegram_delivery_journal_unavailable")
    finally:
        os.close(fd)
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.execute("""create table if not exists deliveries (
        operation_id text primary key, actor integer not null, peer integer not null,
        action_hash text not null, effect_hash text not null, started_at real not null,
        message_id integer, verified_at text)""")
    db.execute("create index if not exists deal_effect on deliveries(effect_hash, started_at)")
    return db


def _reserve(api, operation, actor, peer, action_hash, effect_hash):
    now = datetime.now(timezone.utc).timestamp()
    db = _journal(api)
    try:
        with db:
            db.execute("begin immediate")
            if db.execute("select 1 from deliveries where operation_id=?", (operation,)).fetchone():
                return False
            # An ambiguous prior send of the same content needs reconciliation, even
            # when a later proposal obtains a distinct operation ID.
            if _effect_reserved(db, effect_hash, now - api["IDEMPOTENCY_WINDOW_SEC"]):
                return False
            db.execute("insert into deliveries values (?,?,?,?,?,?,null,null)",
                       (operation, actor, peer, action_hash, effect_hash, now))
        return True
    finally:
        db.close()


def _effect_reserved(db, effect_hash, since):
    return db.execute("""select 1 from deliveries where effect_hash=?
                         and (message_id is null or started_at>=?)""", (effect_hash, since)).fetchone() is not None


def _already_reserved(api, operation, actor, peer, effect_hash):
    if _receipt(api, operation, actor, peer) is not None:
        return True
    db = _journal(api)
    try:
        since = datetime.now(timezone.utc).timestamp() - api["IDEMPOTENCY_WINDOW_SEC"]
        return _effect_reserved(db, effect_hash, since)
    finally:
        db.close()


def _store_receipt(api, operation, mid, at):
    db = _journal(api)
    try:
        with db:
            db.execute("update deliveries set message_id=?, verified_at=? where operation_id=?",
                       (mid, at, operation))
    finally:
        db.close()


def _receipt(api, operation, actor, peer):
    db = _journal(api)
    try:
        row = db.execute("""select operation_id, actor as account_id, peer as peer_id,
                            action_hash, message_id, verified_at from deliveries
                            where operation_id=? and actor=? and peer=?""",
                         (operation, actor, peer)).fetchone()
        return dict(row) if row is not None else None
    finally:
        db.close()


def _delivery_effect(actor, peer, text, reply_to, *, file_sha256="", filename=None):
    return {"action": "send_deal_direct_message", "account_id": actor, "peer_id": peer,
            "text": text, "reply_to_message_id": reply_to,
            "file_sha256": file_sha256, "filename": filename}


async def _direct_target(ctx, actor, peer, reply_to, *, username_hint=None):
    client = await account_client(ctx, actor)
    entity = await resolve_peer(client, peer, actor, kinds=("direct",), username_hint=username_hint)
    account = (await _safe_api_call(client, GetFullUserRequest(entity))).full_user
    if account.id != peer or any(getattr(account, flag, None) for flag in
                                 ("blocked", "contact_require_premium", "send_paid_messages_stars")):
        raise ReadBlocked("telegram_direct_send_restricted")
    if reply_to is not None:
        quoted = await _safe_api_call(client.get_messages, entity, ids=reply_to)
        if quoted is None or message_record(quoted, peer)["id"] != reply_to:
            raise ReadBlocked("telegram_reply_target_unavailable")
    return client, entity


def register_actions(api):
    mcp = api["mcp"]

    @mcp.tool()
    async def tg_send_deal_direct_message(expected_account_id: int, peer_id: int,
            operation_id: str, text: str = "", reply_to_message_id: int | None = None,
            file_path: str = "", file_sha256: str = "", dry_run: bool = True,
            confirm: bool = False, confirmation_text: str = "", approval_code: str = "") -> dict:
        """Preview or deliver one exact text/document to one numeric human DM.

        Uses the existing allowlist, one-time approval, minimum age, anti-spam
        budget and ActionMCP process guard. A reserved operation never resends.
        """
        submitted = False
        try:
            op = str(UUID(operation_id))
            if (op != operation_id or type(peer_id) is not int or peer_id <= 0
                    or type(dry_run) is not bool or type(confirm) is not bool
                    or (reply_to_message_id is not None and
                        (type(reply_to_message_id) is not int or reply_to_message_id <= 0))
                    or not (text.strip() or file_path) or bool(file_path) != bool(file_sha256)
                    or len(text.encode("utf-16-le")) // 2 > (1024 if file_path else api["MAX_MESSAGE_LEN"])):
                raise ReadBlocked("telegram_delivery_contract")
            allowed, reason = api["_check_action_preconditions"](
                str(peer_id), dry_run=dry_run, confirm=confirm, confirmation_text=confirmation_text)
            if not allowed:
                return api["_blocked"](reason or "action preconditions failed")
            client, entity = await _direct_target(api["ctx"], expected_account_id, peer_id,
                                                  reply_to_message_id)
            document = _spool_file(file_path, file_sha256, int(api["MAX_FILE_MB"] * 1024**2)) if file_path else None
            effect = _delivery_effect(expected_account_id, peer_id, text, reply_to_message_id,
                                      file_sha256=file_sha256, filename=document.name if document else None)
            effect_hash = api["_hash_payload"](effect)
            if _already_reserved(api, op, expected_account_id, peer_id, effect_hash):
                return {"success": False, "error_code": "telegram_operation_reserved",
                        "reconciliation_required": True}
            action_hash = api["_hash_payload"]({**effect, "operation_id": op})
            ok, reason, meta = api["_approval_gate"](action_hash=action_hash, dry_run=dry_run,
                                                        approval_code=approval_code)
            if not ok:
                return api["_blocked"](reason or "approval blocked")
            if dry_run:
                return {"success": True, "dry_run": True, "action_hash": action_hash,
                        "operation_id": op, "account_id": expected_account_id, "peer_id": peer_id,
                        "confirmation_text_required": api["CONFIRMATION_PHRASE"], **(meta or {})}
            manager = await api["ctx"].get_manager()
            recent = await manager._is_recent_conversation(entity)
            if not _reserve(api, op, expected_account_id, peer_id, action_hash, effect_hash):
                return {"success": False, "error_code": "telegram_operation_reserved",
                        "reconciliation_required": True}
            submitted = True
            options = {"parse_mode": None, "reply_to": reply_to_message_id,
                       "operation_type": "conversation_reply" if recent else "group_msg",
                       "operation_target_id": entity.id if recent else None, "max_retries": 0}
            if document is None:
                sent = await _safe_api_call(client.send_message, entity, text, link_preview=False, **options)
            else:
                sent = await _safe_api_call(client.send_file, entity, document, caption=text,
                                            force_document=True, **options)
            observed = message_record(sent, peer_id)
            if (not observed["out"] or observed["from_id"] not in (None, expected_account_id)
                    or observed["text"] != text or observed["reply_to_msg_id"] != reply_to_message_id
                    or observed["reply_to_peer_id"] not in (None, peer_id)
                    or observed["has_media"] != bool(document)
                    or (document and observed["document_size"] != document.getbuffer().nbytes)):
                raise ReadBlocked("telegram_transport_receipt_mismatch")
            _store_receipt(api, op, sent.id, observed["date"])
            return {"success": True, "dry_run": False,
                    **_receipt(api, op, expected_account_id, peer_id)}
        except ReadBlocked as exc:
            return {"success": False, "error_code": str(exc), "reconciliation_required": submitted}
        except Exception:
            return {"success": False, "error_code": "telegram_delivery_unavailable",
                    "reconciliation_required": submitted}

    @mcp.tool(annotations={"readOnlyHint": True})
    async def tg_get_deal_delivery(expected_account_id: int, peer_id: int, operation_id: str) -> dict:
        """Read ActionMCP's reservation and exact receipt without sending or retrying."""
        try:
            await account_client(api["ctx"], expected_account_id)
            receipt = _receipt(api, str(UUID(operation_id)), expected_account_id, peer_id)
        except Exception:
            return {"success": False, "error_code": "telegram_delivery_journal_unavailable"}
        return {"success": True, "receipt": receipt}
