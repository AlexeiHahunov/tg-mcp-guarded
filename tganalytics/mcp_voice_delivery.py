"""Private voice publication using the existing guarded ACTIONS client."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict
from pathlib import Path

from telethon import errors, functions as rpc, types as tl, utils

from tganalytics.domain.voice_protocol import (
    LENGTH_UNITS,
    VoiceLimits,
    ack_id,
    app_config_limits,
    append_caption,
    caption_hash,
    chunk_text,
    has_collapsed_quote,
    is_owned,
    is_reply_to,
    length,
    positive_config_number,
    quote,
    reply_topic,
    text_hash,
)
from tganalytics.infra.limiter import CircuitBreakerOpenError
from tganalytics.infra.voice_delivery_journal import VoiceDeliveryJournal
from tganalytics.infra.voice_ipc import (
    MAX_FRAME_BYTES,
    MAX_TRANSCRIPT_BYTES,
    VoiceKey,
    VoiceRejected,
    VoiceReview,
    VoiceScope,
    frame,
    private_dir,
    process_lock,
)
from tganalytics.infra.voice_telegram import (
    WAIT_ERRORS,
    eligible_peer,
    exact_source,
    group_count,
    input_peer,
    owner_client,
    require_voice_session,
    voice_failure,
    voice_safe_call,
)

CAPTION_TOO_LONG = (errors.MediaCaptionTooLongError, errors.MessageTooLongError)
EDIT_FALLBACK = (
    *CAPTION_TOO_LONG,
    errors.MessageEditTimeExpiredError,
    errors.MessageAuthorRequiredError,
    errors.EntityBoundsInvalidError,
)
SEND_REJECTED = (
    errors.ChatWriteForbiddenError,
    errors.UserIsBlockedError,
    errors.UserBannedInChannelError,
    errors.ChatSendPlainForbiddenError,
    errors.MessageTooLongError,
    errors.EntityBoundsInvalidError,
)
HISTORY_LIMIT = 100
RETRY_WINDOW_SEC = 15 * 60
PROBE_CHAR = {"ascii": "A", "cyrillic": "я", "emoji": "😀"}


class VoiceDelivery:
    def __init__(
        self,
        ctx,
        scope,
        journal,
        *,
        caption_override=None,
        caption_unit="utf16",
        message_unit="utf16",
        probe_enabled=False,
    ):
        if caption_unit not in LENGTH_UNITS or message_unit not in LENGTH_UNITS:
            raise ValueError("voice length units must be codepoints, utf16 or utf8")
        if caption_override is not None and not positive_config_number(caption_override):
            raise ValueError("voice caption override must be a positive limit")
        if probe_enabled and scope.mode != "saved_only":
            raise ValueError("voice caption probes require saved_only mode")
        self.ctx = ctx
        self.scope = scope
        self.journal = journal
        self.caption_override = caption_override
        self.caption_unit = caption_unit
        self.message_unit = message_unit
        self.probe_enabled = probe_enabled
        self._limits_cache = None
        self._serial = asyncio.Lock()

    async def execute(self, payload):
        key = None
        operation = None
        try:
            if not isinstance(payload, dict):
                raise VoiceRejected("invalid_voice_request")
            account = payload.get("account_id")
            operation = payload.get("operation")
            if not self.scope.allows(account, self.scope.account_id):
                raise VoiceRejected("voice_outside_scope")
            async with self._serial:
                if operation == "get_limits":
                    client, me = await owner_client(self.ctx, account)
                    limits = await self._limits(client, me, refresh=True)
                    return {
                        "success": True,
                        **asdict(limits),
                        "caption_limit": limits.caption,
                        "message_limit": limits.message,
                    }
                key = VoiceKey(
                    account,
                    payload.get("chat_id"),
                    payload.get("source_message_id"),
                    payload.get("document_id"),
                )
                if not self.scope.allows(account, key.chat_id):
                    raise VoiceRejected("voice_outside_scope")
                if operation == "deliver_voice_transcript":
                    transcript = payload.get("transcript")
                    if (
                        not isinstance(transcript, str)
                        or not transcript.strip()
                        or len(transcript.encode("utf-8")) > MAX_TRANSCRIPT_BYTES
                        or "\x00" in transcript
                    ):
                        raise VoiceRejected("invalid_voice_transcript")
                    return await self._deliver(key, transcript)
                if operation == "probe_caption":
                    return await self._probe(key, payload)
                raise VoiceRejected("invalid_voice_request")
        except VoiceReview as exc:
            if key is not None and operation == "deliver_voice_transcript":
                self.journal.mark_review(key, str(exc))
            return {
                "success": False,
                "error_code": str(exc),
                "terminal": True,
                "reconciliation_required": True,
            }
        except (UnicodeError, RecursionError):
            return {"success": False, "error_code": "invalid_voice_request", "terminal": True}
        except Exception as exc:
            return voice_failure(exc)

    async def _limits(self, client, me, *, refresh=False):
        cached = self._limits_cache
        if (
            not refresh
            and cached
            and cached[0] > time.monotonic()
            and (cached[1].is_premium == bool(me.premium))
        ):
            return cached[1]
        app = await voice_safe_call(client, rpc.help.GetAppConfigRequest(hash=0))
        config = await voice_safe_call(client, rpc.help.GetConfigRequest())
        if not isinstance(app, tl.help.AppConfig):
            raise RuntimeError("voice_app_config_unavailable")
        caption = positive_config_number(config.caption_length_max)
        message = positive_config_number(config.message_length_max)
        if caption is None or message is None:
            raise RuntimeError("invalid_voice_limits")
        limits = VoiceLimits(
            *app_config_limits(app.config),
            caption,
            message,
            bool(me.premium),
            self.caption_override,
            self.caption_unit,
            self.message_unit,
        )
        self._limits_cache = (time.monotonic() + 300, limits)
        return limits

    async def _deliver(self, key, transcript):
        digest = text_hash(transcript)
        row = self.journal.delivery(key)
        if row:
            if row["document_id"] != key.document_id:
                raise VoiceRejected("voice_document_changed")
            if row["done"]:
                return {"success": True, "already_delivered": True, "mode": row["mode"]}
            if row["review"]:
                raise VoiceReview(row["review"])
            if row["transcript_hash"] != digest:
                raise VoiceRejected("voice_transcript_changed")
        if key.chat_id == key.account_id and self.journal.probe(key):
            return {"success": False, "error_code": "voice_probe_pending"}

        client, me = await owner_client(self.ctx, key.account_id)
        peer = await input_peer(client, key.chat_id, key.account_id)
        if not await eligible_peer(client, peer, key, sending=True):
            raise VoiceRejected("voice_outside_scope")
        source, _ = await exact_source(client, peer, key, self.scope)

        if row is None:
            limits = await self._limits(client, me)
            mode = "reply"
            baseline = None
            if is_owned(source, key.account_id):
                if has_collapsed_quote(source):
                    mode = "already_quoted"
                elif (
                    length(append_caption(source, transcript)[0], limits.caption_unit)
                    <= limits.caption
                ):
                    mode = "edit"
                    baseline = caption_hash(source.message or "", source.entities)
            self.journal.reserve(key, digest, mode, baseline, limits.message, limits.message_unit)
            row = self.journal.delivery(key)

        mode = row["mode"]
        if mode == "edit":
            if await self._edit(client, peer, key, source, transcript, row["baseline"]):
                self.journal.finish(key)
                return {"success": True, "mode": "edit"}
            self.journal.fallback_to_reply(key)
            mode = "reply"

        if mode == "reply":
            await self._replies(client, peer, source, key, transcript, row)
        self.journal.finish(key)
        return {"success": True, "mode": mode}

    async def _edit(self, client, peer, key, source, transcript, baseline):
        if not is_owned(source, key.account_id):
            raise VoiceReview("voice_caption_owner_changed")
        if caption_hash(source.message or "", source.entities) != baseline:
            if self._matches_caption(source, transcript, baseline):
                return True
            raise VoiceReview("voice_caption_changed")
        text, entities = append_caption(source, transcript)
        try:
            wire_entities = await self._wire_entities(client, entities)
        except (TypeError, ValueError, errors.UserIdInvalidError):
            return False
        # A mention lookup may take time. Re-read before writing so a human edit
        # during the lookup cannot be overwritten.
        current, _ = await exact_source(client, peer, key, self.scope)
        if caption_hash(current.message or "", current.entities) != baseline:
            if self._matches_caption(current, transcript, baseline):
                return True
            raise VoiceReview("voice_caption_changed")
        try:
            await voice_safe_call(
                client,
                rpc.messages.EditMessageRequest(
                    peer=peer,
                    id=source.id,
                    message=text,
                    entities=wire_entities,
                ),
                flood_sleep_threshold=0,
            )
        except EDIT_FALLBACK:
            return False
        except errors.MessageNotModifiedError:
            pass
        readback, _ = await exact_source(client, peer, key, self.scope)
        if self._matches_caption(readback, transcript, baseline):
            return True
        raise VoiceReview("voice_caption_readback_mismatch")

    @staticmethod
    def _matches_caption(source, transcript, baseline):
        text = source.message or ""
        if not text.endswith(transcript):
            return False
        prefix = text[: len(text) - len(transcript)]
        if prefix and not prefix.endswith("\n\n"):
            return False
        entity = quote(transcript, prefix)
        retained = list(source.entities or ())
        try:
            retained.remove(entity)
        except ValueError:
            return False
        return caption_hash(prefix[:-2] if prefix else "", retained) == baseline

    @staticmethod
    async def _wire_entities(client, entities):
        result = []
        for entity in entities:
            if isinstance(entity, tl.MessageEntityMentionName):
                user = utils.get_input_user(
                    await voice_safe_call(client.get_input_entity, tl.PeerUser(entity.user_id)),
                )
                entity = tl.InputMessageEntityMentionName(entity.offset, entity.length, user)
            result.append(entity)
        return result

    async def _replies(self, client, peer, source, key, transcript, row):
        previous_id = source.id
        for ordinal, text in enumerate(
            chunk_text(transcript, row["message_limit"], row["message_unit"])
        ):
            intent = self.journal.chunk(key, ordinal)
            if intent and intent["text_hash"] != text_hash(text):
                raise VoiceReview("voice_chunk_changed")
            if intent and intent["message_id"]:
                previous_id = max(previous_id, intent["message_id"])
                continue
            if ordinal:
                if (
                    key.chat_id < 0
                    and await group_count(
                        client,
                        peer,
                        key.account_id,
                        sending=True,
                    )
                    is None
                ):
                    raise VoiceRejected("voice_outside_scope")
                source, _ = await exact_source(client, peer, key, self.scope)

            if intent and intent["attempted_at"] is not None:
                found = await self._find_reply(client, peer, key, intent, text)
                if found is not None:
                    self.journal.store_chunk_receipt(key, ordinal, found)
                    previous_id = found
                    continue
                if not intent["retryable"]:
                    if time.time() - intent["attempted_at"] > RETRY_WINDOW_SEC:
                        raise VoiceReview("voice_reply_outcome_unknown")
                    raise ConnectionError("voice_reply_pending_readback")
            if intent is None:
                history, _ = await self._history(client, peer, after_id=0, limit=1)
                latest = max((message.id for message in history), default=0)
                intent = self.journal.reserve_chunk(
                    key,
                    ordinal,
                    text_hash(text),
                    max(previous_id, latest),
                )

            request = rpc.messages.SendMessageRequest(
                peer=peer,
                message=text,
                entities=[quote(text)],
                random_id=intent["random_id"],
                silent=True,
                no_webpage=True,
                clear_draft=False,
                send_as=tl.InputPeerSelf() if isinstance(peer, tl.InputPeerChannel) else None,
                reply_to=tl.InputReplyToMessage(
                    reply_to_msg_id=source.id, top_msg_id=reply_topic(source)
                ),
            )
            self.journal.mark_chunk_attempt(key, ordinal)
            try:
                result = await voice_safe_call(client, request, flood_sleep_threshold=0)
                message_id = ack_id(result, intent["random_id"])
            except errors.RandomIdDuplicateError:
                message_id = await self._find_reply(client, peer, key, intent, text)
                if message_id is None:
                    raise VoiceReview("voice_reply_outcome_unknown") from None
            except (*WAIT_ERRORS, CircuitBreakerOpenError):
                self.journal.mark_wait(key, ordinal)
                raise
            except SEND_REJECTED:
                raise VoiceReview("voice_telegram_rejected_reply") from None
            if message_id and message_id > intent["after_id"]:
                delivered = await voice_safe_call(client.get_messages, peer, ids=message_id)
                if delivered is None or isinstance(delivered, tl.MessageEmpty):
                    raise ConnectionError("voice_reply_readback_unavailable")
                if not self._matches_reply(delivered, key, text, intent["after_id"]):
                    raise VoiceReview("voice_reply_readback_mismatch")
            else:
                message_id = await self._find_reply(client, peer, key, intent, text)
            if message_id is None:
                # A following attempt reconciles the same intent and random ID.
                raise ConnectionError("voice_reply_ack_unavailable")
            self.journal.store_chunk_receipt(key, ordinal, message_id)
            previous_id = message_id

    @staticmethod
    async def _history(client, peer, *, after_id, limit):
        result = await voice_safe_call(
            client,
            rpc.messages.GetHistoryRequest(
                peer=peer,
                offset_id=0,
                offset_date=None,
                add_offset=0,
                limit=limit,
                max_id=0,
                min_id=after_id,
                hash=0,
            ),
        )
        if not isinstance(
            result, (tl.messages.Messages, tl.messages.MessagesSlice, tl.messages.ChannelMessages)
        ):
            raise VoiceReview("voice_reply_history_unavailable")
        return result.messages, bool(getattr(result, "inexact", False))

    async def _find_reply(self, client, peer, key, intent, text):
        rows, inexact = await self._history(
            client, peer, after_id=intent["after_id"], limit=HISTORY_LIMIT
        )
        matches = [
            message.id
            for message in rows
            if self._matches_reply(message, key, text, intent["after_id"])
        ]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1 or inexact or len(rows) >= HISTORY_LIMIT:
            raise VoiceReview("voice_reply_history_ambiguous")
        return None

    @staticmethod
    def _matches_reply(message, key, text, after_id):
        return (
            isinstance(message, tl.Message)
            and message.id > after_id
            and message.peer_id
            and utils.get_peer_id(message.peer_id) == key.chat_id
            and is_owned(message, key.account_id)
            and is_reply_to(message, key.chat_id, key.source_message_id)
            and (message.media is None or isinstance(message.media, tl.MessageMediaEmpty))
            and has_collapsed_quote(message, full=True)
            and message.message in (text, text.strip())
        )

    async def _probe(self, key, payload):
        if not self.probe_enabled or key.chat_id != key.account_id:
            raise VoiceRejected("voice_probe_disabled")
        restore = payload.get("restore_only", False)
        variant, count = payload.get("variant"), payload.get("count")
        if (
            type(restore) is not bool
            or not restore
            and (
                not isinstance(variant, str)
                or variant not in PROBE_CHAR
                or type(count) is not int
                or not 1 <= count <= 8192
            )
        ):
            raise VoiceRejected("invalid_voice_probe")

        client, _ = await owner_client(self.ctx, key.account_id)
        peer = tl.InputPeerSelf()
        if self.journal.probe(key):
            await self._restore_probe(client, peer, key)
        if restore:
            return {"success": True, "restored": True}
        source, _ = await exact_source(client, peer, key, self.scope)
        if not is_owned(source, key.account_id) or source.message or source.entities:
            raise VoiceRejected("voice_probe_requires_blank_fixture")
        candidate = PROBE_CHAR[variant] * count
        self.journal.reserve_probe(key, text_hash(candidate))
        accepted = True
        try:
            await voice_safe_call(
                client,
                rpc.messages.EditMessageRequest(
                    peer=peer,
                    id=source.id,
                    message=candidate,
                    entities=[quote(candidate)],
                ),
                flood_sleep_threshold=0,
            )
            readback, _ = await exact_source(client, peer, key, self.scope)
            if readback.message != candidate or list(readback.entities or []) != [quote(candidate)]:
                raise VoiceReview("voice_probe_readback_mismatch")
        except CAPTION_TOO_LONG:
            accepted = False
        finally:
            await self._restore_probe(client, peer, key)
        return {
            "success": True,
            "accepted": accepted,
            "restored": True,
            **{unit: length(candidate, unit) for unit in sorted(LENGTH_UNITS)},
        }

    async def _restore_probe(self, client, peer, key):
        pending = self.journal.probe(key)
        if pending["document_id"] != key.document_id:
            raise VoiceReview("voice_probe_document_changed")
        source, _ = await exact_source(client, peer, key, self.scope)
        if source.message or source.entities:
            if text_hash(source.message or "") != pending["candidate_hash"]:
                raise VoiceReview("voice_probe_caption_changed")
            try:
                await voice_safe_call(
                    client,
                    rpc.messages.EditMessageRequest(
                        peer=peer,
                        id=source.id,
                        message="",
                        entities=[],
                    ),
                    flood_sleep_threshold=0,
                )
            except errors.MessageNotModifiedError:
                pass
            source, _ = await exact_source(client, peer, key, self.scope)
            if source.message or source.entities:
                raise VoiceReview("voice_probe_restore_failed")
        self.journal.finish_probe(key)


class VoiceDeliverySocket:
    def __init__(self, path, delivery):
        self.path = path
        self.delivery = delivery
        self.handlers = set()

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        try:
            if len(self.handlers) >= 4:
                response = {"success": False, "error_code": "voice_delivery_busy"}
            else:
                self.handlers.add(task)
                line = await asyncio.wait_for(reader.readline(), 3)
                if not line.endswith(b"\n") or len(line) > MAX_FRAME_BYTES:
                    raise ValueError("invalid voice request")
                response = await self.delivery.execute(json.loads(line))
            writer.write(frame(response))
            await asyncio.wait_for(writer.drain(), 3)
        except (OSError, ValueError, TimeoutError, RecursionError):
            pass
        finally:
            self.handlers.discard(task)
            writer.close()
            with suppress(ConnectionError):
                await writer.wait_closed()

    @asynccontextmanager
    async def run(self):
        if self.path.is_symlink() or self.path.exists():
            if not stat.S_ISSOCK(self.path.lstat().st_mode):
                raise ValueError("voice delivery path exists and is not a socket")
            try:
                _, writer = await asyncio.wait_for(asyncio.open_unix_connection(str(self.path)), 1)
            except ConnectionRefusedError:
                self.path.unlink()
            else:
                writer.close()
                await writer.wait_closed()
                raise ValueError("voice delivery socket is already serving")
        server = await asyncio.start_unix_server(
            self.handle,
            str(self.path),
            limit=MAX_FRAME_BYTES,
        )
        try:
            self.path.chmod(0o600)
            yield
        finally:
            server.close()
            handlers = list(self.handlers)
            for task in handlers:
                task.cancel()
            await asyncio.gather(*handlers, return_exceptions=True)
            await server.wait_closed()
            self.path.unlink(missing_ok=True)


@asynccontextmanager
async def voice_delivery_from_env(ctx, *, actions_enabled, unsafe_override):
    account = int(os.environ.get("TG_EVENT_ACCOUNT_ID", "0"))
    scope = VoiceScope.from_env("TG_VOICE_DELIVERY_MODE", account)
    if scope.mode == "off":
        yield
        return
    if not actions_enabled or unsafe_override:
        raise ValueError("voice delivery requires a guarded and enabled ACTIONS server")
    require_voice_session("actions")
    path = Path(os.environ["TG_VOICE_DELIVERY_SOCKET"]).expanduser()
    root = private_dir(path.parent)
    with process_lock(root / "voice-delivery.lock"):
        journal = VoiceDeliveryJournal(root / "voice-deliveries.sqlite3")
        try:
            override = os.environ.get("TG_VOICE_CAPTION_LIMIT")
            delivery = VoiceDelivery(
                ctx,
                scope,
                journal,
                caption_override=int(override) if override else None,
                caption_unit=os.environ.get("TG_VOICE_CAPTION_UNIT", "utf16"),
                message_unit=os.environ.get("TG_VOICE_MESSAGE_UNIT", "utf16"),
                probe_enabled=os.environ.get("TG_VOICE_PROBE_ENABLED", "0") == "1",
            )
            async with VoiceDeliverySocket(path, delivery).run():
                yield
        finally:
            journal.close()
