"""Read a verified owner reply and transcribe its audio with the local ASR."""

from __future__ import annotations

import asyncio
import json
import mimetypes
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from ..infra.voice_ipc import MAX_AUDIO_BYTES, MAX_TRANSCRIPT_BYTES
from . import DispatchError
from .mcp_client import call, exact_message
from .publisher import channel_parent

DEFAULT_ASR_URL = "http://127.0.0.1:18178/v1/audio/transcriptions"
MAX_ASR_RESPONSE_BYTES = 2 * MAX_TRANSCRIPT_BYTES + 65536
AUDIO_MIME = re.compile(r"audio/[a-z0-9._+-]{1,63}")


class VoiceASRUnavailable(DispatchError):
    """Keep the original event queued until local ASR is available again."""

    code = "voice_reply_asr_unavailable"

    def __init__(self):
        super().__init__(self.code)


async def _asr_json(http, method, url, **kwargs):
    async with http.stream(method, url, **kwargs) as response:
        response.raise_for_status()
        body = bytearray()
        async for block in response.aiter_bytes(chunk_size=65536):
            if len(body) + len(block) > MAX_ASR_RESPONSE_BYTES:
                raise ValueError("ASR response too large")
            body.extend(block)
    result = json.loads(body)
    if not isinstance(result, dict):
        raise ValueError("invalid ASR response")
    return result


class VoiceReplies:
    def __init__(self, url: str):
        try:
            address = urlsplit(url)
            port = address.port
        except ValueError:
            raise DispatchError("expected_loopback_asr_url") from None
        if (
            address.scheme != "http"
            or not port
            or address.netloc != f"127.0.0.1:{port}"
            or address.path != "/v1/audio/transcriptions"
            or address.query
            or address.fragment
        ):
            raise DispatchError("expected_loopback_asr_url")
        self.url = url
        self.health_url = f"http://{address.netloc}/health"

    async def transcript(self, read, event, scope, directory: Path) -> str | None:
        channel, message = scope.channel_id, event["message_id"]
        exact = await exact_message(read, channel, message)
        if exact is None:
            raise DispatchError("voice_reply_message_unavailable")
        raw = exact["raw_message"]
        author = raw.get("from_id")
        if (
            raw.get("out") is not True
            or (author is not None and author.get("user_id") != scope.owner_id)
            or channel_parent(raw, channel) != event["reply_to_message_id"]
        ):
            raise DispatchError("voice_reply_message_identity_mismatch")
        document = (raw.get("media") or {}).get("document") or {}
        mime = document.get("mime_type") or ""
        if not mime.startswith("audio/") and not any(
            item.get("_") == "DocumentAttributeAudio"
            for item in (document.get("attributes") or ())
        ):
            return None
        if not AUDIO_MIME.fullmatch(mime):
            mime = "audio/ogg"
        size = document.get("size")
        if type(size) is not int or not 0 < size <= MAX_AUDIO_BYTES:
            raise DispatchError("voice_reply_audio_size_out_of_range")

        # A local health check before downloading avoids repeated Telegram reads
        # of the audio while the tunnel is down.
        async with httpx.AsyncClient(
            trust_env=False, follow_redirects=False, timeout=httpx.Timeout(120, connect=3)
        ) as http:
            try:
                async with asyncio.timeout(4):
                    health = await _asr_json(http, "GET", self.health_url)
                if health.get("status") != "ok":
                    raise ValueError("ASR is unhealthy")
            except (httpx.HTTPError, TimeoutError, ValueError):
                raise VoiceASRUnavailable() from None

            with tempfile.TemporaryDirectory(dir=directory, prefix="voice-reply-") as target:
                result = await call(
                    read, "tg_download_media",
                    group=str(channel), message_id=message, output_dir=target,
                )
                saved = Path(result.get("path") or target).resolve()
                if (
                    result.get("success") is not True
                    or not saved.is_relative_to(Path(target).resolve())
                    or not saved.is_file()
                    or saved.stat().st_size != size
                ):
                    raise DispatchError("voice_reply_download_unavailable")
                extension = mimetypes.guess_extension(mime, strict=False) or ".ogg"
                with saved.open("rb") as audio:
                    return await self._transcribe(http, audio, "reply" + extension, mime)

    async def _transcribe(self, http, audio, name, mime):
        try:
            async with asyncio.timeout(120):
                result = await _asr_json(
                    http, "POST", self.url,
                    files={"file": (name, audio, mime)},
                    data={"language": "ru", "response_format": "json"},
                )
            text = result.get("text")
            if (
                not isinstance(text, str)
                or "\x00" in text
                or len(text.encode("utf-8")) > MAX_TRANSCRIPT_BYTES
            ):
                raise ValueError("invalid ASR transcript")
            return text.strip()
        except (httpx.HTTPError, TimeoutError, ValueError):
            raise VoiceASRUnavailable() from None
