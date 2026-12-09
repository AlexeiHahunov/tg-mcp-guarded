"""Local voice job identity, Unix transport and private runtime files."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import sqlite3
import stat
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path

MAX_AUDIO_BYTES = 20 * 1024 * 1024
MAX_TRANSCRIPT_BYTES = 2 * 1024 * 1024
MAX_FRAME_BYTES = MAX_TRANSCRIPT_BYTES * 6 + 4096
MAX_CHUNK_UNITS = 4096
MODES = {"off", "saved_only", "policy"}


class VoiceRejected(Exception):
    """The source or request is permanently outside the voice policy."""


class VoiceReview(Exception):
    """The result of a Telegram write requires review."""


def positive_id(value, bits=63):
    return type(value) is int and 0 < value < 2**bits


@dataclass(frozen=True)
class VoiceKey:
    account_id: int
    chat_id: int
    source_message_id: int
    document_id: int

    def __post_init__(self):
        if not (
            positive_id(self.account_id)
            and type(self.chat_id) is int
            and 0 < abs(self.chat_id) < 2**63
            and positive_id(self.source_message_id, 31)
            and type(self.document_id) is int
            and self.document_id != 0
            and -(2**63) <= self.document_id < 2**63
        ):
            raise VoiceRejected("invalid_voice_identity")

    @property
    def source_key(self):
        return self.account_id, self.chat_id, self.source_message_id


@dataclass(frozen=True)
class VoiceScope:
    mode: str
    account_id: int
    activation_epoch: int = 0

    def __post_init__(self):
        if self.mode not in MODES or (
            self.mode != "off"
            and not (positive_id(self.account_id) and positive_id(self.activation_epoch))
        ):
            raise ValueError("voice mode requires an explicit account and activation epoch")

    @classmethod
    def from_env(cls, mode_var, account_id):
        mode = os.environ.get(mode_var, "off")
        epoch = int(os.environ.get("TG_VOICE_ACTIVATION_EPOCH", "0")) if mode != "off" else 0
        return cls(mode, account_id, epoch)

    def allows(self, account_id, chat_id):
        return (
            self.mode != "off"
            and type(account_id) is int
            and account_id == self.account_id
            and (self.mode == "policy" or chat_id == self.account_id)
        )


def private_dir(path: Path):
    if not path.is_absolute():
        raise ValueError("voice runtime directory must be absolute")
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    info = path.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or (stat.S_IMODE(info.st_mode) != 0o700)
    ):
        raise ValueError("voice runtime directory must be owner-only (0700)")
    return path


def private_fd(path: Path, flags: int):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    info = os.fstat(fd)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
    ):
        os.close(fd)
        raise ValueError("voice runtime file must be owner-only (0600)")
    return fd


@contextmanager
def process_lock(path: Path):
    with os.fdopen(private_fd(path, os.O_CREAT | os.O_RDWR), "r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def private_db(path: Path):
    os.close(private_fd(path, os.O_CREAT | os.O_RDWR))
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    # Delete transcript bytes when the worker retires an item. Keep the usual
    # transaction journal, inside the owner-only directory.
    db.execute("PRAGMA secure_delete=ON")
    return db


def frame(value):
    return json.dumps(value, ensure_ascii=False).encode("utf-8") + b"\n"


async def voice_request(path: Path, *, timeout=180, **payload):
    async with asyncio.timeout(timeout):
        private_dir(path.parent)
        info = path.lstat()
        if (
            not stat.S_ISSOCK(info.st_mode)
            or info.st_uid != os.getuid()
            or (stat.S_IMODE(info.st_mode) != 0o600)
        ):
            raise ValueError("voice delivery socket must be owner-only (0600)")
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(str(path)), 3)
        try:
            writer.write(frame(payload))
            await writer.drain()
            line = await reader.readline()
            if not line.endswith(b"\n"):
                raise ConnectionError("voice delivery disconnected")
            response = json.loads(line)
            if not isinstance(response, dict):
                raise ValueError("invalid voice response")
            return response
        finally:
            writer.close()
            with suppress(ConnectionError):
                await writer.wait_closed()
