"""Load exact, bounded Telegram context without copying provider metadata."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from . import DispatchError
from .mcp_client import call, exact_message
from .publisher import channel_parent, publication_reference

AMSTERDAM = ZoneInfo("Europe/Amsterdam")
QUEUE_SUMMARY_TASK_KEY = "ai-hahunov-queue-summary"


def utc_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("timezone_required")
    return parsed.astimezone(timezone.utc)


def _entry(message, *, date, outgoing, peer, text, reply, media):
    return {
        "message_id": message,
        "author": "Алексей" if outgoing else peer["name"],
        "direction": "out" if outgoing else "in",
        "date": date.astimezone(AMSTERDAM).isoformat(),
        "text": text,
        "reply_to_message_id": reply,
        "attachment": media,
    }


async def reaction_context(read, event, owner_id):
    chat_id, message_id = event["chat_id"], event["message_id"]
    info = await call(read, "tg_get_group_info", group=str(chat_id))
    if info.get("type") != "user" or info.get("id") != chat_id:
        raise DispatchError("reaction_dialog_identity_unavailable")
    peer = {
        "chat_id": chat_id,
        "name": info.get("title") or info.get("first_name") or str(chat_id),
        "username": info.get("username"),
    }
    exact = await exact_message(read, chat_id, message_id)
    if exact is None:
        raise DispatchError("reacted_message_unavailable")

    raw = exact["raw_message"]
    outgoing = raw.get("out") is True
    if outgoing != event["outgoing"]:
        raise DispatchError("reacted_message_direction_mismatch")
    date = utc_time(raw["date"])
    cutoff = date - timedelta(days=3)
    reply = raw.get("reply_to") or {}
    doc = raw.get("media") or {}
    text = exact.get("text")
    if not isinstance(text, str):
        text = raw.get("message") or ""
    offset = exact.get("next_text_offset")
    while offset is not None:
        page = await call(
            read,
            "tg_get_full_message",
            group=str(chat_id),
            message_id=message_id,
            text_offset=offset,
        )
        if page.get("success") is not True or page.get("text_offset") != offset:
            raise DispatchError("reacted_message_text_incomplete")
        text += page["text"]
        next_offset = page.get("next_text_offset")
        if next_offset is not None and next_offset <= offset:
            raise DispatchError("reacted_message_text_cursor_did_not_advance")
        offset = next_offset

    marked = _entry(
        message_id,
        date=date,
        outgoing=outgoing,
        peer=peer,
        text=text,
        reply=reply.get("reply_to_msg_id"),
        media=doc.get("_"),
    )
    result = await call(
        read,
        "tg_get_messages_since",
        group=str(chat_id),
        cutoff_iso=cutoff.isoformat(),
        offset_id=message_id,
    )
    outcome = result.get("read_outcome") or {}
    messages = result.get("messages")
    if outcome.get("source_read") is not True or not isinstance(messages, list):
        raise DispatchError("reaction_history_unavailable")

    loaded = []
    for message in messages:
        when = utc_time(message["date"])
        if message["id"] >= message_id or not cutoff <= when <= date:
            continue
        history_outgoing = message.get("outgoing")
        if type(history_outgoing) is not bool:
            history_outgoing = message["from_id"] == owner_id
        loaded.append(
            (
                when,
                message["id"],
                _entry(
                    message["id"],
                    date=when,
                    outgoing=history_outgoing,
                    peer=peer,
                    text=message.get("text") or "",
                    reply=message.get("reply_to_msg_id"),
                    media=message.get("media_filename") or message.get("media_type"),
                ),
            )
        )
    loaded.sort(key=lambda item: item[:2])
    return {"peer": peer, "marked": marked, "history": [item[2] for item in loaded]}


def _with_summary_context(registry, material):
    # Acknowledgements are registered materials too. Keep their reply target
    # while resolving numbered decisions against the original summary snapshot.
    ancestor = material
    while ancestor["task_key"] == QUEUE_SUMMARY_TASK_KEY:
        if context_file := ancestor.get("context_file"):
            return dict(material, context_file=context_file)
        parent_id = ancestor["parent_material_id"]
        parent = registry.material(parent_id) if parent_id else None
        if parent is None or parent["revision"] >= ancestor["revision"]:
            break
        ancestor = parent
    return material


async def replied_material(registry, read, event):
    # A reply can point at an attachment or at a previous reply in the chain.
    channel_id = registry.scope.channel_id
    child = event["message_id"]
    message = event["reply_to_message_id"]
    while 0 < message < child:
        material = registry.material_for_message(channel_id, message)
        if material:
            return dict(_with_summary_context(registry, material), matched_parent_message_id=message)
        exact = await exact_message(read, channel_id, message)
        if exact is None:
            break
        raw = exact["raw_message"]
        parent = channel_parent(raw, channel_id)
        reference = publication_reference(raw.get("message"))
        if registry.is_publication_echo(
            {
                "chat_id": channel_id,
                "message_id": message,
                "reply_to_message_id": parent,
                "has_media": raw.get("media") is not None,
            },
            reference,
        ):
            material = registry.material_for_message(channel_id, message)
            if material:
                return dict(_with_summary_context(registry, material), matched_parent_message_id=message)
            raise DispatchError("replied_material_still_publishing")
        child, message = message, parent
    return None
