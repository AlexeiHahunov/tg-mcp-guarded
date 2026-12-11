"""Durable publication receipts, send intents, and the dispatch queue."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
import time
from contextlib import contextmanager
from pathlib import Path

from . import DispatchError, TelegramScope

HERMES_REACTION_FIELDS = (
    "version", "stream_id", "seq", "event_key", "account_id", "kind", "chat_id", "message_id",
    "sender_id", "reactor_id", "emoji", "outgoing", "received_at", "date",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS telegram_scope (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    owner_id INTEGER NOT NULL, channel_id INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS materials (
    material_id TEXT PRIMARY KEY, publish_key TEXT UNIQUE NOT NULL,
    fingerprint TEXT NOT NULL, root_message_id INTEGER NOT NULL,
    parent_material_id TEXT REFERENCES materials(material_id),
    revision INTEGER NOT NULL, created_at TEXT NOT NULL, metadata_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS material_messages (
    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    material_id TEXT NOT NULL REFERENCES materials(material_id), part INTEGER NOT NULL,
    PRIMARY KEY (chat_id, message_id)
);
CREATE INDEX IF NOT EXISTS material_parts ON material_messages(material_id, part);
CREATE TABLE IF NOT EXISTS publish_intents (
    publish_key TEXT NOT NULL, part INTEGER NOT NULL, fingerprint TEXT NOT NULL,
    reference TEXT UNIQUE NOT NULL, chat_id INTEGER NOT NULL, reply_to_msg_id INTEGER NOT NULL,
    has_media INTEGER NOT NULL, after_message_id INTEGER NOT NULL, message_id INTEGER,
    PRIMARY KEY (publish_key, part), UNIQUE (chat_id, message_id)
);
CREATE TABLE IF NOT EXISTS dispatched_events (
    event_key TEXT PRIMARY KEY, kind TEXT NOT NULL, chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL, revision TEXT NOT NULL, payload_json TEXT,
    status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
    available_at REAL NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
    bb_thread_id TEXT, detail TEXT,
    UNIQUE (kind, chat_id, message_id, revision)
);
CREATE INDEX IF NOT EXISTS dispatch_queue ON dispatched_events(status, available_at);
CREATE TABLE IF NOT EXISTS stream_cursor (
    stream_id TEXT PRIMARY KEY, last_seq INTEGER NOT NULL
);
"""


def json_data(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class Registry:
    def __init__(self, directory: Path, scope: TelegramScope):
        self.scope = scope
        self.directory = directory.expanduser().resolve()
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = self.directory.stat()
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise DispatchError("state_directory_requires_private_permissions")
        path = self.directory / "state.sqlite3"
        self._private_file(path)
        self.db = sqlite3.connect(path)
        try:
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.executescript(SCHEMA)
            binding = (scope.owner_id, scope.channel_id)
            with self.db:
                self.db.execute(
                    "INSERT OR IGNORE INTO telegram_scope VALUES (1,?,?)", binding
                )
                existing = self.db.execute(
                    "SELECT owner_id,channel_id FROM telegram_scope WHERE singleton=1"
                ).fetchone()
                if tuple(existing) != binding:
                    raise DispatchError("materials_registry_scope_mismatch")
        except BaseException:
            self.db.close()
            raise

    @staticmethod
    def _private_file(path: Path):
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
        finally:
            os.close(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_mode & 0o077
            or info.st_uid != os.getuid()
        ):
            raise DispatchError("state_file_requires_private_permissions")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    @contextmanager
    def lock(self, name, *, wait_seconds=0):
        path = self.directory / (name + ".lock")
        self._private_file(path)
        with path.open("rb") as handle:
            deadline = time.monotonic() + wait_seconds
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise DispatchError(f"{name}_already_running") from None
                    time.sleep(min(remaining, 0.1))
            yield

    def _material(self, row):
        if row is None:
            return None
        data = dict(row)
        data.update(json.loads(data.pop("metadata_json")))
        data["message_ids"] = [
            item[0]
            for item in self.db.execute(
                "SELECT message_id FROM material_messages WHERE material_id=? ORDER BY part",
                (data["material_id"],),
            )
        ]
        return data

    def publication(self, key):
        return self._material(
            self.db.execute(
                "SELECT * FROM materials WHERE publish_key=?", (key,)
            ).fetchone()
        )

    def material(self, material_id):
        return self._material(
            self.db.execute(
                "SELECT * FROM materials WHERE material_id=?", (material_id,)
            ).fetchone()
        )

    def material_for_message(self, chat_id, message_id):
        return self._material(
            self.db.execute(
                """SELECT materials.* FROM material_messages JOIN materials USING (material_id)
                WHERE chat_id=? AND message_id=?""",
                (chat_id, message_id),
            ).fetchone()
        )

    def intents(self, key):
        return {
            row["part"]: row
            for row in self.db.execute(
                "SELECT * FROM publish_intents WHERE publish_key=?", (key,)
            )
        }

    def start_send(
        self, *, key, part, fingerprint, reference, reply_to, has_file, after_id
    ):
        with self.db:
            self.db.execute(
                """INSERT INTO publish_intents
                (publish_key,part,fingerprint,reference,chat_id,reply_to_msg_id,has_media,
                 after_message_id) VALUES (?,?,?,?,?,?,?,?)""",
                (
                    key,
                    part,
                    fingerprint,
                    reference,
                    self.scope.channel_id,
                    reply_to,
                    has_file,
                    after_id,
                ),
            )
        return self.intents(key)[part]

    def record_message(self, intent, message_id):
        with self.db:
            self.db.execute(
                "UPDATE publish_intents SET message_id=? WHERE reference=? AND message_id IS NULL",
                (message_id, intent["reference"]),
            )

    def release_send(self, intent):
        with self.db:
            self.db.execute(
                "DELETE FROM publish_intents WHERE reference=? AND message_id IS NULL",
                (intent["reference"],),
            )

    def is_publication_echo(self, event, reference):
        chat, message = event["chat_id"], event["message_id"]
        return bool(
            self.db.execute(
                """SELECT 1 FROM material_messages WHERE chat_id=? AND message_id=?
            UNION ALL SELECT 1 FROM publish_intents WHERE chat_id=? AND (
                message_id=? OR (reference=? AND message_id IS NULL
                    AND after_message_id<? AND reply_to_msg_id=? AND (has_media=0 OR ?))
            )""",
                (
                    chat,
                    message,
                    chat,
                    message,
                    reference,
                    message,
                    event["reply_to_message_id"],
                    bool(event.get("has_media")),
                ),
            ).fetchone()
        )

    def finalize(
        self, metadata, *, key, material_id, fingerprint, revision, created_at, ids
    ):
        with self.db:
            self.db.execute(
                "INSERT INTO materials VALUES (?,?,?,?,?,?,?,?)",
                (
                    material_id,
                    key,
                    fingerprint,
                    ids[0],
                    metadata["parent_material_id"],
                    revision,
                    created_at,
                    json_data(
                        {
                            name: value
                            for name, value in metadata.items()
                            if name != "parent_material_id"
                        }
                    ),
                ),
            )
            self.db.executemany(
                "INSERT INTO material_messages VALUES (?,?,?,?)",
                [
                    (self.scope.channel_id, message, material_id, part)
                    for part, message in enumerate(ids)
                ],
            )
            self.db.execute("DELETE FROM publish_intents WHERE publish_key=?", (key,))
        return self.publication(key)

    def cursor(self):
        row = self.db.execute("SELECT stream_id,last_seq FROM stream_cursor").fetchone()
        return tuple(row) if row is not None else (None, 0)

    def reserve_hermes_reactions(self, reactions):
        """Choose the route before attempting an effect in the second database."""
        accepted = []
        with self.db:
            for event, revision in reactions:
                replay = {field: event[field] for field in HERMES_REACTION_FIELDS}
                self.db.execute(
                    "INSERT OR IGNORE INTO dispatched_events "
                    "(event_key,kind,chat_id,message_id,revision,payload_json,status,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(event_key) DO UPDATE SET payload_json=excluded.payload_json "
                    "WHERE status='routing_hermes' AND payload_json IS NULL",
                    (event["event_key"], event["kind"], event["chat_id"], event["message_id"],
                     revision, json_data(replay), "routing_hermes", time.time()),
                )
                row = self.db.execute(
                    "SELECT payload_json FROM dispatched_events "
                    "WHERE event_key=? AND status='routing_hermes'",
                    (event["event_key"],),
                ).fetchone()
                if row is not None:
                    accepted.append(json.loads(row["payload_json"]))
        return accepted

    def pending_hermes_reactions(self):
        rows = self.db.execute(
            "SELECT payload_json FROM dispatched_events WHERE status='routing_hermes' "
            "AND payload_json IS NOT NULL ORDER BY rowid LIMIT 20"
        )
        return [json.loads(row["payload_json"]) for row in rows]

    def ingest(self, stream_id, last_seq, events, *, routed_keys=()):
        now = time.time()
        with self.db:
            self.db.executemany(
                "UPDATE dispatched_events SET status='routed_hermes',payload_json=NULL,updated_at=? "
                "WHERE event_key=? AND status='routing_hermes'",
                [(now, key) for key in routed_keys],
            )
            self.db.executemany(
                """INSERT OR IGNORE INTO dispatched_events
                (event_key,kind,chat_id,message_id,revision,payload_json,updated_at)
                VALUES (?,?,?,?,?,?,?)""",
                [
                    (
                        event["event_key"],
                        event["kind"],
                        event["chat_id"],
                        event["message_id"],
                        revision,
                        json_data(event),
                        now,
                    )
                    for event, revision in events
                ],
            )
            self.db.execute(
                "DELETE FROM stream_cursor WHERE stream_id<>?", (stream_id,)
            )
            self.db.execute(
                """INSERT INTO stream_cursor VALUES (?,?) ON CONFLICT(stream_id) DO UPDATE
                SET last_seq=excluded.last_seq""",
                (stream_id, last_seq),
            )

    def recover_dispatches(self):
        with self.db:
            self.db.execute(
                "UPDATE dispatched_events SET status='pending' WHERE status='preparing'"
            )
            self.db.execute(
                """UPDATE dispatched_events SET status='uncertain', detail='interrupted_bb_command',
                payload_json=NULL, updated_at=? WHERE status='starting'""",
                (time.time(),),
            )

    def claim(self):
        with self.db:
            row = self.db.execute(
                """UPDATE dispatched_events
                SET status='preparing', attempts=attempts+1, updated_at=?
                WHERE rowid=(SELECT rowid FROM dispatched_events
                    WHERE status='pending' AND available_at<=?
                    ORDER BY available_at,rowid LIMIT 1)
                RETURNING payload_json,attempts""",
                (time.time(), time.time()),
            ).fetchone()
        return (json.loads(row[0]), row[1]) if row else None

    def begin_dispatch(self, key):
        with self.db:
            changed = self.db.execute(
                """UPDATE dispatched_events SET status='starting', updated_at=?
                WHERE event_key=? AND status='preparing'""",
                (time.time(), key),
            ).rowcount
        if changed != 1:
            raise DispatchError("event_already_reserved")

    def retry_dispatch(self, key, delay):
        with self.db:
            self.db.execute(
                """UPDATE dispatched_events SET status='pending', available_at=?, updated_at=?
                WHERE event_key=? AND status='preparing'""",
                (time.time() + delay, time.time(), key),
            )

    def finish_dispatch(self, key, status, *, thread=None, detail=None):
        with self.db:
            self.db.execute(
                """UPDATE dispatched_events SET status=?, bb_thread_id=?, detail=?,
                payload_json=NULL, updated_at=? WHERE event_key=?""",
                (status, thread, detail, time.time(), key),
            )

    def next_due(self):
        return self.db.execute(
            "SELECT MIN(available_at) FROM dispatched_events WHERE status='pending'"
        ).fetchone()[0]
