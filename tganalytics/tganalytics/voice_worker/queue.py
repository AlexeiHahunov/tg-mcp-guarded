"""Atomically retain received jobs and their independent READ stream cursor."""

import time

from tganalytics.infra.voice_ipc import VoiceKey, VoiceRejected, private_db

SCHEMA = """
CREATE TABLE IF NOT EXISTS cursor (
    slot INTEGER PRIMARY KEY CHECK (slot=1), stream_id TEXT NOT NULL, seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    chat_id INTEGER NOT NULL, source_id INTEGER NOT NULL, document_id INTEGER NOT NULL,
    date_epoch INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending', transcript TEXT,
    available_at REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    detail TEXT,
    PRIMARY KEY (chat_id, source_id)
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available_at);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


class VoiceQueue:
    def __init__(self, path, scope):
        self.scope = scope
        self.db = private_db(path)
        self.db.executescript(SCHEMA)
        try:
            with self.db:
                self.db.execute(
                    "INSERT OR IGNORE INTO meta VALUES ('account', ?)", (str(scope.account_id),)
                )
                account = self.db.execute("SELECT value FROM meta WHERE key='account'").fetchone()
                if account[0] != str(scope.account_id):
                    raise ValueError("voice worker state belongs to another account")
        except Exception:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def cursor(self):
        row = self.db.execute("SELECT stream_id,seq FROM cursor").fetchone()
        return tuple(row) if row else (None, 0)

    def ingest(self, stream, seq, events):
        accepted = []
        for event in events:
            if event.get("kind") != "voice_message":
                continue
            try:
                key = VoiceKey(
                    self.scope.account_id,
                    event.get("chat_id"),
                    event.get("message_id"),
                    event.get("document_id"),
                )
            except VoiceRejected:
                continue
            epoch = event.get("date_epoch")
            if (
                self.scope.allows(key.account_id, key.chat_id)
                and type(epoch) is int
                and epoch > self.scope.activation_epoch
            ):
                accepted.append((key.chat_id, key.source_message_id, key.document_id, epoch))
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO jobs(chat_id,source_id,document_id,date_epoch) VALUES (?,?,?,?)",
                accepted,
            )
            self.db.execute(
                "INSERT INTO cursor VALUES (1,?,?) ON CONFLICT(slot) DO UPDATE SET "
                "stream_id=excluded.stream_id,seq=excluded.seq",
                (stream, seq),
            )

    def due(self, now):
        pause = self.db.execute("SELECT value FROM meta WHERE key='telegram_pause'").fetchone()
        if pause and float(pause[0]) > now:
            return None
        return self.db.execute(
            "SELECT * FROM jobs WHERE state='pending' AND available_at<=? "
            "ORDER BY available_at,rowid LIMIT 1",
            (now,),
        ).fetchone()

    def transcribed(self, job, transcript):
        with self.db:
            self.db.execute(
                "UPDATE jobs SET transcript=? WHERE chat_id=? AND source_id=?",
                (transcript, job["chat_id"], job["source_id"]),
            )

    def finish(self, job, state, detail):
        with self.db:
            self.db.execute(
                "UPDATE jobs SET state=?,detail=?,transcript=NULL WHERE chat_id=? AND source_id=?",
                (state, detail, job["chat_id"], job["source_id"]),
            )

    def defer(self, job, status, wait=0):
        delay = max(min(5 * 2 ** min(job["attempts"], 6), 300), wait)
        now = time.time()
        with self.db:
            self.db.execute(
                "UPDATE jobs SET attempts=attempts+1,available_at=?,detail=? "
                "WHERE chat_id=? AND source_id=?",
                (now + delay, status, job["chat_id"], job["source_id"]),
            )
            if status == "telegram_flood_wait":
                self.db.execute(
                    "INSERT INTO meta VALUES ('telegram_pause', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(now + delay),),
                )
