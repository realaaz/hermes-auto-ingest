"""Durable SQLite queue (WAL): jobs, docs, written facts, checkpoints.

Production rules encoded here:
- one atomic claim (BEGIN IMMEDIATE), no double-processing;
- lease + heartbeat; stale running jobs are reclaimed after a crash;
- smallest file first, so one huge PDF never blocks quick documents;
- exponential retry up to max_attempts, then dead (failed);
- backpressure: bounded pending jobs and queued bytes at the door.
"""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS docs (
    doc_hash TEXT PRIMARY KEY,
    path TEXT NOT NULL,
    name TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    mtime REAL,
    session_id TEXT,
    platform TEXT,
    status TEXT NOT NULL DEFAULT 'queued',
    pages_total INTEGER,
    pages_done INTEGER NOT NULL DEFAULT 0,
    chunks_done INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    doc_hash TEXT NOT NULL UNIQUE,
    path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    session_id TEXT,
    platform TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at REAL NOT NULL DEFAULT 0,
    lease_expires_at REAL,
    heartbeat_at REAL,
    last_error TEXT,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_pending ON jobs(state, size_bytes, created_at);
CREATE TABLE IF NOT EXISTS doc_facts (
    doc_hash TEXT NOT NULL,
    chunk_ix INTEGER NOT NULL,
    fact_id INTEGER,
    page INTEGER NOT NULL,
    PRIMARY KEY (doc_hash, chunk_ix)
);
"""


@dataclass
class Job:
    id: int
    doc_hash: str
    path: str
    size_bytes: int
    session_id: str | None
    platform: str | None
    attempts: int


class QueueDB:
    def __init__(self, db_path: Path | str, *, max_pending: int = 32,
                 max_queued_bytes: int = 1 << 30, lease_s: float = 300.0,
                 max_attempts: int = 3):
        self.path = Path(db_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.max_pending = max_pending
        self.max_queued_bytes = max_queued_bytes
        self.lease_s = lease_s
        self.max_attempts = max_attempts
        self.conn = sqlite3.connect(str(self.path), timeout=30,
                                    isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # -- admission -------------------------------------------------------
    def enqueue(self, *, doc_hash: str, path: str, size_bytes: int,
                session_id: str | None, platform: str | None,
                mtime: float | None) -> bool:
        """Return False when the queue door is shut (backpressure/dupe done)."""
        now = time.time()
        row = self.conn.execute(
            "SELECT status FROM docs WHERE doc_hash=?", (doc_hash,)).fetchone()
        if row is not None and row["status"] in ("done", "partial"):
            return False  # already ingested
        pending, queued = self.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(size_bytes),0) FROM jobs "
            "WHERE state IN ('pending','running')").fetchone()
        if pending >= self.max_pending or queued + size_bytes > self.max_queued_bytes:
            return False
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                "INSERT OR IGNORE INTO docs(doc_hash,path,name,size_bytes,mtime,"
                "session_id,platform,status,created_at) VALUES(?,?,?,?,?,?,?,'queued',?)",
                (doc_hash, path, Path(path).name, size_bytes, mtime,
                 session_id, platform, now))
            self.conn.execute(
                "INSERT OR IGNORE INTO jobs(doc_hash,path,size_bytes,session_id,"
                "platform,created_at) VALUES(?,?,?,?,?,?)",
                (doc_hash, path, size_bytes, session_id, platform, now))
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return True

    # -- claiming ----------------------------------------------------------
    def reclaim_stale(self) -> int:
        now = time.time()
        cur = self.conn.execute(
            "UPDATE jobs SET state='pending', lease_expires_at=NULL "
            "WHERE state='running' AND lease_expires_at IS NOT NULL "
            "AND lease_expires_at < ?", (now,))
        return cur.rowcount or 0

    def claim_next(self) -> Job | None:
        now = time.time()
        self.reclaim_stale()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT * FROM jobs WHERE state='pending' AND next_retry_at<=? "
                "ORDER BY size_bytes ASC, created_at ASC LIMIT 1", (now,)).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None
            self.conn.execute(
                "UPDATE jobs SET state='running', attempts=attempts+1, "
                "lease_expires_at=?, heartbeat_at=? WHERE id=?",
                (now + self.lease_s, now, row["id"]))
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return Job(id=row["id"], doc_hash=row["doc_hash"], path=row["path"],
                   size_bytes=row["size_bytes"], session_id=row["session_id"],
                   platform=row["platform"], attempts=row["attempts"] + 1)

    def heartbeat(self, job_id: int) -> None:
        now = time.time()
        self.conn.execute(
            "UPDATE jobs SET heartbeat_at=?, lease_expires_at=? WHERE id=?",
            (now, now + self.lease_s, job_id))

    # -- outcomes ----------------------------------------------------------
    def fail(self, job: Job, error: str) -> None:
        now = time.time()
        if job.attempts >= self.max_attempts:
            self.conn.execute(
                "UPDATE jobs SET state='failed', last_error=?, lease_expires_at=NULL "
                "WHERE id=?", (error[:500], job.id))
            self.conn.execute(
                "UPDATE docs SET status='failed' WHERE doc_hash=?", (job.doc_hash,))
        else:
            delay = min(300, 5 * (2 ** job.attempts))
            self.conn.execute(
                "UPDATE jobs SET state='pending', next_retry_at=?, last_error=?, "
                "lease_expires_at=NULL WHERE id=?",
                (now + delay, error[:500], job.id))

    def finish(self, job: Job, status: str, pages_total: int | None) -> None:
        self.conn.execute(
            "UPDATE jobs SET state='done', lease_expires_at=NULL WHERE id=?", (job.id,))
        self.conn.execute(
            "UPDATE docs SET status=?, pages_total=?, pages_done=COALESCE(?,pages_done) "
            "WHERE doc_hash=?", (status, pages_total, pages_total, job.doc_hash))

    def checkpoint(self, doc_hash: str, pages_done: int, chunks_done: int) -> None:
        self.conn.execute(
            "UPDATE docs SET pages_done=?, chunks_done=? WHERE doc_hash=?",
            (pages_done, chunks_done, doc_hash))

    def record_fact(self, doc_hash: str, chunk_ix: int, fact_id: int | None, page: int) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO doc_facts(doc_hash,chunk_ix,fact_id,page) "
            "VALUES(?,?,?,?)", (doc_hash, chunk_ix, fact_id, page))

    def fact_ids(self, doc_hash: str) -> list[int]:
        rows = self.conn.execute(
            "SELECT fact_id FROM doc_facts WHERE doc_hash=? AND fact_id IS NOT NULL "
            "ORDER BY chunk_ix", (doc_hash,)).fetchall()
        return [r[0] for r in rows]

    def pages_done(self, doc_hash: str) -> int:
        row = self.conn.execute(
            "SELECT pages_done FROM docs WHERE doc_hash=?", (doc_hash,)).fetchone()
        return int(row[0]) if row else 0

    def chunks_done(self, doc_hash: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) FROM doc_facts WHERE doc_hash=?", (doc_hash,)).fetchone()
        return int(row[0]) if row else 0

    def recent_docs(self, limit: int = 5) -> list[dict]:
        rows = self.conn.execute(
            "SELECT name,status,pages_done,pages_total,chunks_done FROM docs "
            "ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict:
        rows = self.conn.execute(
            "SELECT state, COUNT(*) c FROM jobs GROUP BY state").fetchall()
        return {r["state"]: r["c"] for r in rows}
