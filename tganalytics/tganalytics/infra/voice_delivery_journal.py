"""Private, metadata-only write intents and Telegram receipts."""

import secrets
import time

from .voice_ipc import private_db

SCHEMA = """
CREATE TABLE IF NOT EXISTS deliveries (
    account_id INTEGER NOT NULL, chat_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
    document_id INTEGER NOT NULL, transcript_hash TEXT NOT NULL,
    mode TEXT NOT NULL, baseline TEXT, message_limit INTEGER NOT NULL,
    message_unit TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0, review TEXT,
    PRIMARY KEY (account_id, chat_id, source_id)
);
CREATE TABLE IF NOT EXISTS chunks (
    account_id INTEGER NOT NULL, chat_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
    ordinal INTEGER NOT NULL, text_hash TEXT NOT NULL, after_id INTEGER NOT NULL,
    random_id INTEGER NOT NULL UNIQUE, attempted_at REAL,
    retryable INTEGER NOT NULL DEFAULT 0, message_id INTEGER,
    PRIMARY KEY (account_id, chat_id, source_id, ordinal)
);
CREATE TABLE IF NOT EXISTS caption_probes (
    account_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
    document_id INTEGER NOT NULL, candidate_hash TEXT NOT NULL,
    PRIMARY KEY (account_id, source_id)
);
"""


class VoiceDeliveryJournal:
    def __init__(self, path):
        self.db = private_db(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)

    def close(self):
        self.db.close()

    def delivery(self, key):
        return self.db.execute(
            "SELECT * FROM deliveries WHERE account_id=? AND chat_id=? AND source_id=?",
            key.source_key,
        ).fetchone()

    def reserve(self, key, digest, mode, baseline, message_limit, message_unit):
        with self.db:
            self.db.execute(
                "INSERT INTO deliveries VALUES (?,?,?,?,?,?,?,?,?,0,NULL)",
                (
                    *key.source_key,
                    key.document_id,
                    digest,
                    mode,
                    baseline,
                    message_limit,
                    message_unit,
                ),
            )

    def fallback_to_reply(self, key):
        with self.db:
            self.db.execute(
                "UPDATE deliveries SET mode='reply' WHERE account_id=? AND chat_id=? AND source_id=?",
                key.source_key,
            )

    def finish(self, key):
        with self.db:
            self.db.execute(
                "UPDATE deliveries SET done=1 WHERE account_id=? AND chat_id=? AND source_id=?",
                key.source_key,
            )

    def mark_review(self, key, reason):
        with self.db:
            self.db.execute(
                "UPDATE deliveries SET review=? "
                "WHERE account_id=? AND chat_id=? AND source_id=? AND done=0",
                (reason, *key.source_key),
            )

    def chunk(self, key, ordinal):
        return self.db.execute(
            "SELECT * FROM chunks WHERE account_id=? AND chat_id=? AND source_id=? AND ordinal=?",
            (*key.source_key, ordinal),
        ).fetchone()

    def reserve_chunk(self, key, ordinal, digest, after_id):
        random_id = int.from_bytes(secrets.token_bytes(8), "little", signed=True)
        with self.db:
            self.db.execute(
                "INSERT INTO chunks VALUES (?,?,?,?,?,?,?,NULL,0,NULL)",
                (*key.source_key, ordinal, digest, after_id, random_id or 1),
            )
        return self.chunk(key, ordinal)

    def mark_chunk_attempt(self, key, ordinal):
        with self.db:
            self.db.execute(
                "UPDATE chunks SET attempted_at=?,retryable=0 "
                "WHERE account_id=? AND chat_id=? AND source_id=? AND ordinal=?",
                (time.time(), *key.source_key, ordinal),
            )

    def mark_wait(self, key, ordinal):
        with self.db:
            self.db.execute(
                "UPDATE chunks SET retryable=1 "
                "WHERE account_id=? AND chat_id=? AND source_id=? AND ordinal=?",
                (*key.source_key, ordinal),
            )

    def store_chunk_receipt(self, key, ordinal, message_id):
        with self.db:
            self.db.execute(
                "UPDATE chunks SET message_id=? "
                "WHERE account_id=? AND chat_id=? AND source_id=? AND ordinal=?",
                (message_id, *key.source_key, ordinal),
            )

    def probe(self, key):
        return self.db.execute(
            "SELECT * FROM caption_probes WHERE account_id=? AND source_id=?",
            (key.account_id, key.source_message_id),
        ).fetchone()

    def reserve_probe(self, key, candidate_hash):
        with self.db:
            self.db.execute(
                "INSERT INTO caption_probes VALUES (?,?,?,?)",
                (key.account_id, key.source_message_id, key.document_id, candidate_hash),
            )

    def finish_probe(self, key):
        with self.db:
            self.db.execute(
                "DELETE FROM caption_probes WHERE account_id=? AND source_id=?",
                (key.account_id, key.source_message_id),
            )
