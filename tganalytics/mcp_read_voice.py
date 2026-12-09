"""Observe voice updates and spool exact voice audio using the live READ client."""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import time
from collections import OrderedDict
from datetime import timezone
from pathlib import Path

from telethon import types as tl, utils

from tganalytics.domain.voice_protocol import is_owned, voice_document
from tganalytics.infra.voice_ipc import VoiceKey, VoiceRejected, private_dir
from tganalytics.infra.voice_telegram import (
    CATCH_UP_SECONDS,
    eligible_peer,
    exact_source,
    group_count,
    human_peer,
    input_peer,
    megagroup,
    message_epoch,
    voice_failure,
    voice_safe_call,
)

LOG = logging.getLogger(__name__)
GROUP_CACHE_TTL = 60
GROUP_CACHE_MAX = 256
DOWNLOAD_BLOCK = 512 * 1024
AUDIO_TYPES = {"audio/ogg", "audio/opus", "audio/mpeg", "audio/mp4", "audio/wav", "application/ogg"}


class VoiceReader:
    def __init__(self, scope, spool_dir):
        self.scope = scope
        self.spool_dir = private_dir(spool_dir)
        self._voice_checks = asyncio.Semaphore(4)
        self._downloads = asyncio.Semaphore(2)
        self._group_sizes = OrderedDict()

    async def _group_size(self, client, marked_id, hint=None):
        async with self._voice_checks:
            cached = self._group_sizes.get(marked_id)
            if cached and cached[0] > time.monotonic():
                self._group_sizes.move_to_end(marked_id)
                return cached[1]
            peer = (
                hint
                if isinstance(hint, tl.InputPeerChannel) and (utils.get_peer_id(hint) == marked_id)
                else await input_peer(client, marked_id, self.scope.account_id)
            )
            count = await group_count(client, peer, self.scope.account_id)
            self._group_sizes[marked_id] = (time.monotonic() + GROUP_CACHE_TTL, count)
            self._group_sizes.move_to_end(marked_id)
            if len(self._group_sizes) > GROUP_CACHE_MAX:
                self._group_sizes.popitem(last=False)
            return count

    async def observe(self, event, client, socket):
        account = self.scope.account_id
        message = event.message
        document = voice_document(message)
        if document is None or message.edit_date is not None or not message.peer_id:
            return
        chat = utils.get_peer_id(message.peer_id)
        epoch = message_epoch(message)
        if not self.scope.allows(account, chat) or epoch <= max(
            self.scope.activation_epoch, time.time() - CATCH_UP_SECONDS
        ):
            return
        try:
            kind, count = await self._classify(event, client, chat)
            if not kind:
                return
            key = VoiceKey(account, chat, message.id, document.id)
            outgoing = is_owned(message, account)
            sender = message.from_id
            sender_id = (
                utils.get_peer_id(sender)
                if sender
                else (account if outgoing else chat if kind == "direct" else None)
            )
            audio = next(
                attr
                for attr in document.attributes
                if isinstance(attr, tl.DocumentAttributeAudio) and attr.voice
            )
            await socket.append(
                {
                    "kind": "voice_message",
                    "chat_id": key.chat_id,
                    "peer_kind": kind,
                    "message_id": key.source_message_id,
                    "outgoing": outgoing,
                    "sender_id": sender_id,
                    "document_id": key.document_id,
                    "mime_type": (
                        document.mime_type
                        if document.mime_type in AUDIO_TYPES
                        else "application/octet-stream"
                    ),
                    "duration": int(audio.duration),
                    "file_size": document.size,
                    "participants_count": count,
                    "date": message.date.astimezone(timezone.utc).isoformat(),
                    "date_epoch": epoch,
                    "has_caption": bool(message.message),
                }
            )
        except VoiceRejected:
            return
        except Exception as exc:
            LOG.warning("Voice update could not be verified (%s)", type(exc).__name__)

    async def _classify(self, event, client, chat):
        kind = event.message.peer_id
        if isinstance(kind, tl.PeerUser):
            if chat == self.scope.account_id:
                return "saved", None
            entity = event.chat
            if entity is None or getattr(entity, "min", False):
                async with self._voice_checks:
                    peer = await input_peer(client, chat, self.scope.account_id)
                    entity = await voice_safe_call(client.get_entity, peer)
            return ("direct" if human_peer(entity, chat) else None), None

        if isinstance(kind, tl.PeerChat):
            count = await self._group_size(client, chat)
            return ("chat" if count is not None else None), count
        if isinstance(kind, tl.PeerChannel):
            hint = event.chat
            if isinstance(hint, tl.Channel) and (
                not megagroup(hint) or (hint.participants_count or 0) > 5
            ):
                return None, None
            count = await self._group_size(client, chat, event.input_chat)
            return ("megagroup" if count is not None else None), count
        return None, None

    async def download(self, client, key):
        if not self.scope.allows(key.account_id, key.chat_id):
            raise VoiceRejected("voice_outside_scope")
        async with self._downloads, asyncio.timeout(105):
            peer = await input_peer(client, key.chat_id, key.account_id)
            if not await eligible_peer(client, peer, key):
                raise VoiceRejected("voice_outside_scope")
            source, doc = await exact_source(client, peer, key, self.scope)
            return await self._write_audio(client, source, doc)

    async def _write_audio(self, client, source, doc):
        size = 0
        path = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=self.spool_dir,
                prefix="voice-",
                suffix=".part",
                delete=False,
            ) as file:
                path = Path(file.name)
                stream = client.iter_download(
                    source.media,
                    file_size=doc.size,
                    request_size=DOWNLOAD_BLOCK,
                )
                try:
                    while size < doc.size:
                        block = await voice_safe_call(anext, stream, None)
                        if not block or size + len(block) > doc.size:
                            raise VoiceRejected("voice_audio_size_mismatch")
                        file.write(block)
                        size += len(block)
                finally:
                    await stream.close()
            audio = path.with_suffix(".ogg")
            os.replace(path, audio)
            return {
                "success": True,
                "spool_file": audio.name,
                "file_size": size,
                "mime_type": doc.mime_type if doc.mime_type in AUDIO_TYPES else "audio/ogg",
            }
        finally:
            if path is not None:
                path.unlink(missing_ok=True)

    async def download_result(self, client, account, chat, message, document):
        try:
            result = await self.download(client, VoiceKey(account, chat, message, document))
        except Exception as exc:
            return voice_failure(exc)
        return result
