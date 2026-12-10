"""Private durable inbox for incoming Telegram events; no Telegram or model calls."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
import uuid
from pathlib import Path

from .voice_ipc import MAX_AUDIO_BYTES, VoiceKey, VoiceRejected

VOICE_FIELDS = (
    "kind", "chat_id", "peer_kind", "message_id", "outgoing", "sender_id",
    "document_id", "mime_type", "duration", "file_size", "participants_count",
    "date", "date_epoch", "has_caption",
)


OWNER_REACTION_EMOJI = "👾"
EVENT_VERSION = 1
WATCH_MESSAGE_FIELDS = (
    "kind", "chat_id", "message_id", "sender_id", "outgoing", "date",
    "reply_to_message_id", "has_media", "media_type", "watch_message",
)


def _fingerprint(fields: dict) -> str:
    return hashlib.sha256(json.dumps(fields, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


class EventSpool:
    def __init__(
        self, path: Path, account_id: int, peers: set[int], max_events: int = 10000,
        restore_peers: bool = False, include_owner_outgoing: bool = False,
        *,
        allow_dm_reactions: bool = False,
        allow_unsigned_channel_outgoing: bool = False,
        allow_voice_messages: bool = False,
    ):
        if not peers or account_id <= 0 or max_events < 1:
            raise ValueError("account, peers and positive retention are required")
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(path.parent, 0o700)
        self.db = sqlite3.connect(path)
        os.chmod(path, 0o600)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT UNIQUE NOT NULL,
                payload TEXT NOT NULL, received REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS seen (
                event_key TEXT PRIMARY KEY, seen_order INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS checkpoints (peer INTEGER PRIMARY KEY, message_id INTEGER);
            CREATE TABLE IF NOT EXISTS watched_peers (peer INTEGER PRIMARY KEY, watermark INTEGER NOT NULL);
        """)
        old = self.db.execute("SELECT value FROM meta WHERE key='binding'").fetchone()
        if old and restore_peers:
            old_account, old_peers = json.loads(old[0])
            if old_account != account_id:
                self.db.close()
                raise ValueError("spool account binding differs")
            peers.update(old_peers)
        binding = json.dumps([account_id, sorted(peers)])
        if old and old[0] != binding:
            if not restore_peers:
                self.db.close()
                raise ValueError("spool account/peer binding differs; use a new spool")
            self.db.execute("UPDATE meta SET value=? WHERE key='binding'", (binding,))
        self.db.execute("INSERT OR IGNORE INTO meta VALUES ('binding', ?)", (binding,))
        self.db.execute(
            "INSERT OR IGNORE INTO meta VALUES ('stream_id', ?)", (str(uuid.uuid4()),)
        )
        # Preserve the dedupe ledger when upgrading an existing spool.
        self.db.execute("INSERT OR IGNORE INTO seen SELECT event_key,seq FROM events")
        self.db.commit()
        self.account_id = account_id
        self.include_owner_outgoing = include_owner_outgoing is True
        self.allow_dm_reactions = allow_dm_reactions is True
        self.allow_voice_messages = allow_voice_messages is True
        self.allow_unsigned_channel_outgoing = allow_unsigned_channel_outgoing is True
        if self.allow_dm_reactions:
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS reaction_revisions "
                "(identity TEXT PRIMARY KEY, reaction_date TEXT)"
            )
        self.peers, self.max_events = peers, max_events
        self.stream_id = self.db.execute(
            "SELECT value FROM meta WHERE key='stream_id'"
        ).fetchone()[0]

    def checkpoint(self, peer: int):
        row = self.db.execute(
            "SELECT message_id FROM checkpoints WHERE peer=?", (peer,)
        ).fetchone()
        return row[0] if row else None

    def add_peer(self, peer: int, message_id: int):
        if type(peer) is not int or peer == 0 or message_id < 0:
            raise ValueError("invalid peer checkpoint")
        if peer in self.peers:
            return
        with self.db:
            self.db.execute("UPDATE meta SET value=? WHERE key='binding'",
                            (json.dumps([self.account_id, sorted(self.peers | {peer})]),))
            self.db.execute("INSERT OR IGNORE INTO checkpoints VALUES (?,?)", (peer, message_id))
        self.peers.add(peer)

    def watched_peers(self) -> dict[int, int]:
        return dict(self.db.execute("SELECT peer,watermark FROM watched_peers"))

    def watch_peer(self, peer: int, watermark: int) -> int:
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO watched_peers VALUES (?,?)", (peer, watermark))
        return self.watched_peers()[peer]

    def unwatch_peer(self, peer: int) -> None:
        with self.db:
            self.db.execute("DELETE FROM watched_peers WHERE peer=?", (peer,))

    def message_key(self, payload: dict) -> str:
        return _fingerprint({
            "kind": payload["kind"], "account_id": self.account_id,
            "chat_id": payload["chat_id"], "message_id": payload["message_id"],
        })

    def envelope(self, payload: dict, seq: int, key: str, received: float) -> dict:
        return dict(
            payload, version=EVENT_VERSION, account_id=self.account_id, stream_id=self.stream_id,
            seq=seq, event_key=key, received_at=int(received),
            date=payload.get("date") or payload.get("reaction_date"),
            sender_id=payload.get("sender_id", payload.get("reactor_id")),
        )

    def seed(self, peer: int, message_id: int):
        if peer not in self.peers:
            raise ValueError("peer outside scope")
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO checkpoints VALUES (?,?)", (peer, message_id)
            )

    def advance_checkpoint(self, peer: int, message_id: int):
        if peer not in self.peers:
            raise ValueError("peer outside scope")
        with self.db:
            self.db.execute(
                "INSERT INTO checkpoints VALUES (?,?) ON CONFLICT(peer) DO UPDATE SET "
                "message_id=MAX(message_id, excluded.message_id)",
                (peer, message_id),
            )

    def _accepts(self, payload: dict) -> bool:
        peer = payload["chat_id"]
        kind = payload.get("kind")
        if kind == "owner_reaction":
            return (
                self.allow_dm_reactions and peer > 0 and peer != self.account_id
                and payload.get("reactor_id") == self.account_id
                and payload.get("emoji") == OWNER_REACTION_EMOJI
            )
        if kind == "voice_message":
            return self.allow_voice_messages and self._accepts_voice(payload)
        if kind == "new_message" and payload.get("watch_message") is True:
            return (
                peer in self.watched_peers()
                and payload.get("outgoing") is False
                and type(payload.get("sender_id")) is int
                and payload["sender_id"] not in (0, self.account_id)
            )
        if peer not in self.peers:
            return False
        outgoing = payload.get("outgoing")
        if kind == "channel_owner_reply" and outgoing is not True:
            return False
        sender = payload.get("sender_id")
        return not outgoing or (self.include_owner_outgoing and (
            sender == self.account_id or (
                self.allow_unsigned_channel_outgoing and kind == "channel_owner_reply"
                and peer < -1_000_000_000_000 and sender is None
            )
        ))

    def _accepts_voice(self, payload):
        peer = payload["chat_id"]
        kind = payload.get("peer_kind")
        count = payload.get("participants_count")
        try:
            VoiceKey(self.account_id, peer, payload.get("message_id"), payload.get("document_id"))
        except VoiceRejected:
            return False
        return (
            (kind == "saved" and peer == self.account_id and count is None)
            or (kind == "direct" and peer > 0 and peer != self.account_id and count is None)
            or (kind == "chat" and -1_000_000_000_000 < peer < 0
                and type(count) is int and 1 <= count <= 5)
            or (kind == "megagroup" and peer < -1_000_000_000_000
                and type(count) is int and 1 <= count <= 5)
        ) and (
            all(field in payload for field in VOICE_FIELDS)
            and type(payload.get("outgoing")) is bool
            and type(payload.get("file_size")) is int
            and 0 < payload["file_size"] <= MAX_AUDIO_BYTES
            and type(payload.get("date_epoch")) is int
            and (not payload["outgoing"] or payload.get("sender_id") == self.account_id)
        )

    def _record_reaction_revision(self, payload: dict) -> str | None:
        fields = {name: payload[name] for name in (
            "kind", "chat_id", "message_id", "reactor_id", "emoji",
        )}
        fields["account_id"] = self.account_id
        identity = _fingerprint(fields)
        date = payload.get("reaction_date") or None
        previous = self.db.execute(
            "SELECT reaction_date FROM reaction_revisions WHERE identity=?", (identity,),
        ).fetchone()
        if previous is not None and (not date or (previous[0] and date <= previous[0])):
            return None
        self.db.execute(
            "INSERT INTO reaction_revisions VALUES (?,?) ON CONFLICT(identity) DO UPDATE SET "
            "reaction_date=excluded.reaction_date", (identity, date),
        )
        if previous == (None,):
            # Telegram may expose the timestamp later for the same selected reaction.
            return None
        return _fingerprint(dict(fields, reaction_date=date or ""))

    def append(self, payload: dict) -> bool:
        if not self._accepts(payload):
            return False
        kind = payload.get("kind")
        if kind == "voice_message":
            payload = {field: payload[field] for field in VOICE_FIELDS}
        elif kind == "new_message" and payload.get("watch_message") is True:
            payload = {field: payload[field] for field in WATCH_MESSAGE_FIELDS}
        encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        with self.db:
            if kind == "owner_reaction":
                key = self._record_reaction_revision(payload)
                if key is None:
                    return False
            elif kind == "voice_message":
                key = _fingerprint({
                    "kind": kind, "account_id": self.account_id, "chat_id": payload["chat_id"],
                    "message_id": payload["message_id"], "document_id": payload["document_id"],
                })
            elif kind == "channel_owner_reply" or payload.get("watch_message") is True:
                key = self.message_key(payload)
            else:
                key = hashlib.sha256(encoded.encode()).hexdigest()
            if self.db.execute(
                "SELECT 1 FROM seen WHERE event_key=?", (key,)
            ).fetchone():
                return False
            result = self.db.execute(
                "INSERT OR IGNORE INTO events(event_key,payload,received) VALUES (?,?,?)",
                (key, encoded, time.time()),
            )
            if kind not in {"owner_reaction", "voice_message"} and not payload.get("watch_message"):
                self.db.execute(
                    "INSERT INTO checkpoints VALUES (?,?) ON CONFLICT(peer) DO UPDATE SET "
                    "message_id=MAX(message_id, excluded.message_id)",
                    (payload["chat_id"], payload["message_id"]),
                )
            self.db.execute("INSERT INTO seen VALUES (?,?)", (key, result.lastrowid))
            # Hash-only ledger outlives payloads, but remains bounded too.
            self.db.execute(
                "DELETE FROM seen WHERE event_key IN "
                "(SELECT event_key FROM seen ORDER BY seen_order DESC LIMIT -1 OFFSET ?)",
                (self.max_events * 10,),
            )
            # seq is never reset. A lagging consumer gets an explicit retention gap.
            boundary = self.db.execute(
                "SELECT seq FROM events ORDER BY seq DESC LIMIT 1 OFFSET ?",
                (self.max_events - 1,),
            ).fetchone()
            if boundary:
                removed = self.db.execute(
                    "SELECT MAX(seq) FROM events WHERE seq<?", (boundary[0],)
                ).fetchone()[0]
                if removed is not None:
                    self.db.execute(
                        "INSERT OR REPLACE INTO meta VALUES ('retention_floor', ?)",
                        (str(removed),),
                    )
                    self.db.execute("DELETE FROM events WHERE seq<=?", (removed,))
        return result.rowcount == 1

    def read(self, after_seq: int, limit: int = 20) -> dict:
        if after_seq < 0 or not 1 <= limit <= 100:
            raise ValueError("invalid cursor or limit")
        low, high = self.db.execute("SELECT MIN(seq), MAX(seq) FROM events").fetchone()
        floor = self.db.execute(
            "SELECT value FROM meta WHERE key='retention_floor'"
        ).fetchone()
        if after_seq and floor and after_seq < int(floor[0]):
            return {
                "error": "cursor_expired",
                "oldest_seq": low,
                "latest_seq": high,
                "stream_id": self.stream_id,
            }
        rows = self.db.execute(
            "SELECT seq,event_key,payload,received FROM events WHERE seq>? ORDER BY seq LIMIT ?",
            (after_seq, limit),
        ).fetchall()
        return {
            "stream_id": self.stream_id,
            "retention_floor": int(floor[0]) if floor else 0,
            "history_truncated": bool(floor),
            "dedupe_capacity": self.max_events * 10,
            "events": [self.envelope(json.loads(p), seq, key, received) for seq, key, p, received in rows],
            "next_cursor": rows[-1][0] if rows else after_seq,
            "latest_seq": high or 0,
            "oldest_seq": low or 0,
        }

    def close(self):
        self.db.close()
