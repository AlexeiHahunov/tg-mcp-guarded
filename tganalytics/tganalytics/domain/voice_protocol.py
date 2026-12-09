"""Telegram voice validation and formatting with no transport side effects."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256

from telethon import types as tl
from telethon import utils

from tganalytics.infra.voice_ipc import MAX_AUDIO_BYTES, MAX_CHUNK_UNITS, VoiceRejected

LENGTH_UNITS = {"codepoints", "utf16", "utf8"}
WORD_JOINER = "\u2060"


def voice_document(message):
    if not isinstance(message, tl.Message) or message.post:
        return None
    media = message.media
    if not isinstance(media, tl.MessageMediaDocument) or (
        media.ttl_seconds is not None or media.video or media.round
    ):
        return None
    document = media.document
    if (
        isinstance(document, tl.Document)
        and 0 < document.size <= MAX_AUDIO_BYTES
        and any(
            isinstance(attr, tl.DocumentAttributeAudio) and attr.voice
            for attr in document.attributes
        )
    ):
        return document
    return None


def is_owned(message, account_id):
    if message.from_id is not None:
        return message.from_id == tl.PeerUser(account_id)
    return isinstance(message.peer_id, tl.PeerUser) and (
        bool(message.out) or message.peer_id.user_id == account_id
    )


def utf16_len(text):
    return len(text.encode("utf-16-le")) // 2


def length(text, unit):
    if unit == "utf16":
        return utf16_len(text)
    if unit == "utf8":
        return len(text.encode("utf-8"))
    return len(text)


def quote(text, prefix=""):
    return tl.MessageEntityBlockquote(
        offset=utf16_len(prefix),
        length=utf16_len(text),
        collapsed=True,
    )


def append_caption(message, transcript):
    prefix = f"{message.message}\n\n" if message.message else ""
    return prefix + transcript, [*(message.entities or []), quote(transcript, prefix)]


def chunk_text(text, limit, unit):
    """Keep every character, preferring paragraph or word boundaries."""
    parts = []
    start = 0
    end_of_content = len(text.rstrip())
    while start < len(text):
        end = start
        units = 0
        while end < len(text):
            units += length(text[end], unit)
            if units > limit:
                break
            end += 1
        if end == start:
            raise VoiceRejected("voice_message_limit_too_small")
        if end < len(text):
            middle = start + (end - start) // 2
            paragraph = text.rfind("\n\n", middle, end)
            word = next(
                (i for i in range(end - 1, middle - 1, -1) if text[i].isspace()),
                -1,
            )
            split = paragraph + 2 if paragraph >= 0 else word + 1
            if start < split < end_of_content:
                end = split
        part = text[start:end]
        if not part.strip():
            raise VoiceRejected("unsendable_voice_whitespace")
        parts.append(part)
        start = end
    return parts


def reply_chunks(text, limit, unit):
    if length(text, unit) <= limit and text == text.strip():
        return [text]

    # Telegram trims spaces at the edges of a reply and may discard the
    # quote entity with them. Preserve the separator inside the quote.
    parts = chunk_text(text, limit - 2 * length(WORD_JOINER, unit), unit)
    return [
        (WORD_JOINER if part[0].isspace() else "")
        + part
        + (WORD_JOINER if part[-1].isspace() else "")
        for part in parts
    ]


def has_collapsed_quote(message, *, full=False):
    text = message.message or ""
    if not text.strip():
        return False
    encoded = text.encode("utf-16-le")
    start = utf16_len(text[: len(text) - len(text.lstrip())])
    end = utf16_len(text.rstrip())
    for entity in message.entities or ():
        if not isinstance(entity, tl.MessageEntityBlockquote) or not entity.collapsed:
            continue
        if not 0 <= entity.offset < end or entity.offset + entity.length < end:
            continue
        if entity.offset <= start:
            return True
        offset_bytes = 2 * entity.offset
        if not full and encoded[offset_bytes - 4 : offset_bytes] == b"\n\0\n\0":
            return True
    return False


def text_hash(text):
    return sha256(text.encode("utf-8")).hexdigest()


def caption_hash(text, entities):
    digest = sha256(text.encode("utf-8"))
    for entity in entities or ():
        digest.update(b"\0")
        digest.update(bytes(entity))
    return digest.hexdigest()


def is_reply_to(message, chat_id, source_id):
    reply = message.reply_to
    return (
        isinstance(reply, tl.MessageReplyHeader)
        and reply.reply_to_msg_id == source_id
        and (reply.reply_to_peer_id is None or utils.get_peer_id(reply.reply_to_peer_id) == chat_id)
    )


def reply_topic(source):
    reply = source.reply_to
    if isinstance(reply, tl.MessageReplyHeader) and reply.forum_topic:
        topic = reply.reply_to_top_id or reply.reply_to_msg_id
        if topic and topic not in (1, source.id):
            return topic
    return None


def ack_id(result, random_id):
    if isinstance(result, tl.UpdateShortSentMessage):
        return result.id
    updates = (
        [result.update] if isinstance(result, tl.UpdateShort) else getattr(result, "updates", [])
    )
    return next(
        (
            item.id
            for item in updates
            if isinstance(item, tl.UpdateMessageID) and item.random_id == random_id
        ),
        None,
    )


def positive_config_number(value):
    if type(value) in (int, float) and 0 < value <= 100_000 and int(value) == value:
        return int(value)
    return None


def app_config_limits(value):
    config = {}
    if isinstance(value, tl.JsonObject):
        config = {
            item.key: positive_config_number(item.value.value)
            for item in value.value
            if isinstance(item.value, tl.JsonNumber)
        }
    return config.get("caption_length_limit_premium"), config.get("caption_length_limit_default")


@dataclass(frozen=True)
class VoiceLimits:
    premium_caption: int | None
    default_caption: int | None
    generic_caption: int
    server_message: int
    is_premium: bool
    caption_override: int | None
    caption_unit: str
    message_unit: str

    @property
    def caption(self):
        account_limit = self.premium_caption if self.is_premium else self.default_caption
        return self.caption_override or account_limit or self.generic_caption

    @property
    def message(self):
        return min(MAX_CHUNK_UNITS, self.server_message)
