"""Durable voice consumer for the READ socket, local ASR and ACTIONS socket."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time

import httpx

from tganalytics.dispatcher.mcp_client import call, tool_session
from tganalytics.infra.event_socket import read_event_socket
from tganalytics.infra.voice_ipc import (
    MAX_AUDIO_BYTES,
    MAX_TRANSCRIPT_BYTES,
    VoiceKey,
    private_dir,
    private_fd,
    voice_request,
)

LOG = logging.getLogger(__name__)
ASR_BASE = "http://127.0.0.1:18178"
SPOOL_NAME = re.compile(r"voice-[a-z0-9_]{8}\.(?:ogg|part)")
ORPHAN_SECONDS = 600
ASR_RESPONSE_BYTES = 2 * MAX_TRANSCRIPT_BYTES + 65536
AUDIO_UPLOAD = {
    "audio/mpeg": ("voice.mp3", "audio/mpeg"),
    "audio/mp4": ("voice.m4a", "audio/mp4"),
    "audio/wav": ("voice.wav", "audio/wav"),
}


class VoiceRetry(Exception):
    """Fixed diagnostic codes for retryable failures."""

    def __init__(self, code, wait=0):
        self.code = code
        self.wait = wait


class VoiceWorker:
    def __init__(self, queue, events, read_url, actions, spool, http: httpx.AsyncClient):
        self.queue = queue
        self.events = str(events)
        self.read_url = read_url
        self.actions = actions
        self.spool = private_dir(spool)
        self.http = http
        self.scope = queue.scope
        self.wakeup = asyncio.Event()
        self._last_sweep = 0

    def sweep(self, now):
        for path in self.spool.iterdir():
            if SPOOL_NAME.fullmatch(path.name):
                try:
                    if now - path.lstat().st_mtime > ORPHAN_SECONDS:
                        path.unlink(missing_ok=True)
                except FileNotFoundError:
                    pass

    async def receive(self, timeout=30):
        known_stream, after = self.queue.cursor()
        result = await read_event_socket(
            self.events, after, limit=20, timeout_seconds=timeout if known_stream else 0
        )
        stream = result.get("stream_id")
        if not stream or result.get("account_id") != self.scope.account_id:
            return False
        if result.get("error") == "cursor_expired":
            if known_stream == stream:
                LOG.warning("Voice events retention gap. Resuming at the oldest available event.")
            self.queue.ingest(stream, max(0, result["oldest_seq"] - 1), [])
        elif result.get("error"):
            return False
        elif known_stream != stream:
            # Replay retained events even when starting the worker after READ.
            # The activation epoch and the delivery journal filter old work.
            floor = result.get("retention_floor", 0)
            if floor:
                LOG.warning("Voice event history is truncated.")
            self.queue.ingest(stream, floor, [])
        elif result["events"]:
            self.queue.ingest(stream, result["next_cursor"], result["events"])
            self.wakeup.set()
        return result.get("receiver_ready", False)

    async def _receive_forever(self):
        while True:
            try:
                now = time.time()
                if now - self._last_sweep >= 60:
                    self.sweep(now)
                    self._last_sweep = now
                if await self.receive():
                    continue
            except Exception as exc:
                LOG.warning("Voice event stream unavailable (%s)", type(exc).__name__)
            await asyncio.sleep(2)

    async def process_next(self):
        job = self.queue.due(time.time())
        if job is None:
            return False
        key = VoiceKey(self.scope.account_id, job["chat_id"], job["source_id"], job["document_id"])
        if (
            not self.scope.allows(key.account_id, key.chat_id)
            or job["date_epoch"] <= self.scope.activation_epoch
        ):
            self.queue.finish(job, "skipped", "voice_outside_scope")
            return True

        try:
            transcript = job["transcript"]
            if transcript is None:
                await self._check_asr()
                async with tool_session(self.read_url) as session:
                    downloaded = await call(
                        session,
                        "tg_download_voice_audio",
                        expected_account_id=key.account_id,
                        chat_id=key.chat_id,
                        message_id=key.source_message_id,
                        expected_document_id=key.document_id,
                    )
                if downloaded.get("success") is not True:
                    self._failure(job, downloaded, "voice_read_unavailable")
                    return True
                transcript = await self._transcribe(downloaded)
                if not transcript.strip():
                    self.queue.finish(job, "done", "empty_transcript")
                    return True
                self.queue.transcribed(job, transcript)

            result = await voice_request(
                self.actions,
                operation="deliver_voice_transcript",
                account_id=key.account_id,
                chat_id=key.chat_id,
                source_message_id=key.source_message_id,
                document_id=key.document_id,
                transcript=transcript,
            )
            if result.get("success") is True:
                self.queue.finish(job, "done", "delivered")
            else:
                self._failure(job, result, "voice_delivery_unavailable")
        except VoiceRetry as exc:
            self._defer(job, exc.code, exc.wait)
        except Exception as exc:
            LOG.warning("Voice processing interrupted (%s)", type(exc).__name__)
            self.queue.defer(job, "voice_processing_unavailable")
        return True

    def _failure(self, job, result, unavailable):
        if result.get("terminal") is True:
            review = result.get("reconciliation_required") is True
            status = "voice_reconciliation_required" if review else "voice_source_rejected"
            LOG.warning("Voice job completed with %s", status)
            self.queue.finish(job, "review" if review else "skipped", status)
            return
        wait = result.get("retry_after_sec")
        if result.get("error_code") == "telegram_flood_wait" and type(wait) is int and wait > 0:
            self._defer(job, "telegram_flood_wait", wait)
        else:
            self._defer(job, unavailable)

    def _defer(self, job, code, wait=0):
        if job["detail"] != code:
            LOG.warning("Voice job deferred (%s)", code)
        self.queue.defer(job, code, wait)

    async def _check_asr(self):
        try:
            async with asyncio.timeout(4):
                health = await self._asr_json("GET", "/health")
            if (
                health.get("status"),
                health.get("engine"),
                health.get("model"),
                health.get("backend"),
            ) != ("ok", "transcribe.cpp", "parakeet-ultra", "MTL0"):
                raise ValueError("unexpected ASR health")
        except Exception:
            raise VoiceRetry("voice_asr_unavailable") from None

    async def _transcribe(self, result):
        filename = result.get("spool_file")
        if (
            not isinstance(filename, str)
            or not SPOOL_NAME.fullmatch(filename)
            or (not filename.endswith(".ogg"))
        ):
            raise VoiceRetry("voice_audio_unavailable")
        path = self.spool / filename
        try:
            with os.fdopen(private_fd(path, os.O_RDONLY), "rb") as file:
                size = os.fstat(file.fileno()).st_size
                if not 0 < size <= MAX_AUDIO_BYTES or size != result.get("file_size"):
                    raise VoiceRetry("voice_audio_unavailable")
                try:
                    name, mime = AUDIO_UPLOAD.get(
                        result.get("mime_type"), ("voice.ogg", "audio/ogg")
                    )
                    async with asyncio.timeout(120):
                        response = await self._asr_json(
                            "POST",
                            "/v1/audio/transcriptions",
                            files={"file": (name, file, mime)},
                            data={"response_format": "json", "language": "ru"},
                        )
                    transcript = response.get("text")
                    if (
                        not isinstance(transcript, str)
                        or len(transcript.encode("utf-8")) > MAX_TRANSCRIPT_BYTES
                        or "\x00" in transcript
                    ):
                        raise ValueError("invalid transcription")
                    # An ASR response may pad its outer edges. Preserve every
                    # interior separator when splitting or retrying delivery.
                    return transcript.strip()
                except Exception:
                    raise VoiceRetry("voice_asr_unavailable") from None
        finally:
            path.unlink(missing_ok=True)

    async def _asr_json(self, method, path, **kwargs):
        async with self.http.stream(method, ASR_BASE + path, **kwargs) as response:
            response.raise_for_status()
            body = bytearray()
            async for block in response.aiter_bytes(chunk_size=65536):
                if len(body) + len(block) > ASR_RESPONSE_BYTES:
                    raise ValueError("ASR response too large")
                body.extend(block)
        result = json.loads(body)
        if not isinstance(result, dict):
            raise ValueError("invalid ASR response")
        return result

    async def _work_forever(self):
        while True:
            self.wakeup.clear()
            if await self.process_next():
                continue
            try:
                await asyncio.wait_for(self.wakeup.wait(), 1)
            except TimeoutError:
                pass

    async def run(self):
        async with asyncio.TaskGroup() as taskgroup:
            taskgroup.create_task(self._receive_forever())
            taskgroup.create_task(self._work_forever())
