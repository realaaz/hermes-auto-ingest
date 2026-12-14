"""Durable SQLite queue (WAL): jobs, docs, written facts, checkpoints.

Rules encoded here:
- connection per thread (WAL-safe parallel consumers);
- atomic claim with lease owner token fencing: stale/zombie workers cannot
  heartbeat, checkpoint, finish or fail a job they no longer own;
- reclaim dead-letters poison jobs (attempts exhausted) with backoff;
- smallest file first; backpressure decided inside the write transaction;
- outcomes are single transactions.
"""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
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
    owner_token TEXT,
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

SCHEMA_VERSION = 2


class LeaseLost(Exception):
    """This worker no longer owns the job (reclaimed by another worker)."""


@dataclass
class Job:
    id: int
    doc_hash: str
    path: str
    size_bytes: int
    session_id: str | None
    platform: str | None
    attempts: int
    owner_token: str | None = None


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
        self._local = threading.local()
        self._schema_lock = threading.Lock()
        conn = self._conn()
        conn.executescript(SCHEMA)
        self._migrate(conn)

    # -- connections -----------------------------------------------------
    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(str(self.path), timeout=30,
                                    isolation_level=None, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA synchronous=NORMAL")
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()
            if mode is not None and str(mode[0]).lower() != "wal":
                pass  # explicit non-WAL fallback is still safe with busy_timeout
            self._local.conn = conn
        return conn

    @property
    def conn(self) -> sqlite3.Connection:  # compat for tests/scripts
        return self._conn()

    def _migrate(self, conn: sqlite3.Connection) -> None:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)")}
        if "owner_token" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN owner_token TEXT")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version',?)",
            (str(SCHEMA_VERSION),))

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def _fenced(self, conn, job: Job):
        """UPDATE guard fragment: only the current lease owner may mutate."""
        now = time.time()
        return ("AND owner_token=? AND state='running' AND lease_expires_at>?",
                (job.owner_token, now))

    def _require(self, cur, what: str) -> None:
        if not cur.rowcount:
            raise LeaseLost(what)

    # -- admission -------------------------------------------------------
    def enqueue(self, *, doc_hash: str, path: str, size_bytes: int,
                session_id: str | None, platform: str | None,
                mtime: float | None) -> str:
        """Return 'queued', 'duplicate', 'backpressure' or 'dead'."""
        conn = self._conn()
        now = time.time()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT status FROM docs WHERE doc_hash=?", (doc_hash,)).fetchone()
            if row is not None and row["status"] in ("done", "partial"):
                conn.execute("COMMIT")
                return "duplicate"
            if row is not None and row["status"] == "failed":
                conn.execute("COMMIT")
                return "dead"
            job = conn.execute(
                "SELECT state FROM jobs WHERE doc_hash=?", (doc_hash,)).fetchone()
            if job is not None and job["state"] in ("pending", "running"):
                conn.execute("COMMIT")
                return "duplicate"
            pending, queued = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(size_bytes),0) FROM jobs "
                "WHERE state IN ('pending','running')").fetchone()
            if pending >= self.max_pending or queued + size_bytes > self.max_queued_bytes:
                conn.execute("COMMIT")
                return "backpressure"
            conn.execute(
                "INSERT OR IGNORE INTO docs(doc_hash,path,name,size_bytes,mtime,"
                "session_id,platform,status,created_at) VALUES(?,?,?,?,?,?,?,'queued',?)",
                (doc_hash, path, Path(path).name, size_bytes, mtime,
                 session_id, platform, now))
            if job is None:
                conn.execute(
                    "INSERT INTO jobs(doc_hash,path,size_bytes,session_id,"
                    "platform,created_at) VALUES(?,?,?,?,?,?)",
                    (doc_hash, path, size_bytes, session_id, platform, now))
            else:  # a finished/failed job row exists: revive it cleanly
                conn.execute(
                    "UPDATE jobs SET state='pending', attempts=0, next_retry_at=0, "
                    "lease_expires_at=NULL, owner_token=NULL, last_error=NULL, "
                    "path=?, size_bytes=?, session_id=?, platform=? WHERE doc_hash=?",
                    (path, size_bytes, session_id, platform, doc_hash))
                conn.execute(
                    "UPDATE docs SET status='queued', pages_done=0, chunks_done=0, "
                    "pages_total=NULL WHERE doc_hash=?", (doc_hash,))
                conn.execute("DELETE FROM doc_facts WHERE doc_hash=?", (doc_hash,))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return "queued"

    # -- claiming ----------------------------------------------------------
    def reclaim_stale(self) -> int:
        conn = self._conn()
        now = time.time()
        conn.execute("BEGIN IMMEDIATE")
        try:
            dead = conn.execute(
                "SELECT id, doc_hash FROM jobs WHERE state='running' "
                "AND lease_expires_at IS NOT NULL AND lease_expires_at < ? "
                "AND attempts >= ?", (now, self.max_attempts)).fetchall()
            for r in dead:
                conn.execute(
                    "UPDATE jobs SET state='failed', lease_expires_at=NULL, "
                    "owner_token=NULL, last_error='lease expired after max attempts' "
                    "WHERE id=?", (r["id"],))
                conn.execute(
                    "UPDATE docs SET status='failed' WHERE doc_hash=?", (r["doc_hash"],))
            cur = conn.execute(
                "UPDATE jobs SET state='pending', lease_expires_at=NULL, owner_token=NULL, "
                "next_retry_at=? WHERE state='running' AND lease_expires_at IS NOT NULL "
                "AND lease_expires_at < ? AND attempts < ?",
                (now + 30, now, self.max_attempts))
            n = (cur.rowcount or 0) + len(dead)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return n

    def claim_next(self) -> Job | None:
        conn = self._conn()
        now = time.time()
        self.reclaim_stale()
        token = uuid.uuid4().hex
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM jobs WHERE state='pending' AND next_retry_at<=? "
                "ORDER BY size_bytes ASC, created_at ASC LIMIT 1", (now,)).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            conn.execute(
                "UPDATE jobs SET state='running', attempts=attempts+1, owner_token=?, "
                "lease_expires_at=?, heartbeat_at=? WHERE id=?",
                (token, now + self.lease_s, now, row["id"]))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return Job(id=row["id"], doc_hash=row["doc_hash"], path=row["path"],
                   size_bytes=row["size_bytes"], session_id=row["session_id"],
                   platform=row["platform"], attempts=row["attempts"] + 1,
                   owner_token=token)

    def heartbeat(self, job: Job) -> None:
        now = time.time()
        frag, params = self._fenced(self._conn(), job)
        cur = self._conn().execute(
            f"UPDATE jobs SET heartbeat_at=?, lease_expires_at=? WHERE id=? {frag}",
            (now, now + self.lease_s, job.id, *params))
        self._require(cur, "heartbeat: lease lost")

    # -- outcomes ----------------------------------------------------------
    def fail(self, job: Job, error: str, *, terminal: bool = False) -> None:
        conn = self._conn()
        now = time.time()
        frag, params = self._fenced(conn, job)
        conn.execute("BEGIN IMMEDIATE")
        try:
            if terminal or job.attempts >= self.max_attempts:
                cur = conn.execute(
                    f"UPDATE jobs SET state='failed', last_error=?, lease_expires_at=NULL, "
                    f"owner_token=NULL WHERE id=? {frag}", (error[:500], job.id, *params))
                self._require(cur, "fail: lease lost")
                conn.execute(
                    "UPDATE docs SET status='failed' WHERE doc_hash=?", (job.doc_hash,))
            else:
                delay = min(300, 5 * (2 ** job.attempts))
                cur = conn.execute(
                    f"UPDATE jobs SET state='pending', next_retry_at=?, last_error=?, "
                    f"lease_expires_at=NULL, owner_token=NULL WHERE id=? {frag}",
                    (now + delay, error[:500], job.id, *params))
                self._require(cur, "fail: lease lost")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def finish(self, job: Job, status: str, pages_total: int | None) -> None:
        conn = self._conn()
        frag, params = self._fenced(conn, job)
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute(
                f"UPDATE jobs SET state='done', lease_expires_at=NULL, owner_token=NULL "
                f"WHERE id=? {frag}", (job.id, *params))
            self._require(cur, "finish: lease lost")
            if status == "done":
                conn.execute(
                    "UPDATE docs SET status=?, pages_total=?, pages_done=COALESCE(?,pages_done) "
                    "WHERE doc_hash=?", (status, pages_total, pages_total, job.doc_hash))
            else:  # partial: keep the real pages_done from checkpoints
                conn.execute(
                    "UPDATE docs SET status=?, pages_total=? WHERE doc_hash=?",
                    (status, pages_total, job.doc_hash))
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def checkpoint(self, job: Job, pages_done: int, chunks_done: int) -> None:
        conn = self._conn()
        frag, params = self._fenced(conn, job)
        # Fencing is on jobs; docs row is keyed by the same job's doc.
        cur = conn.execute(f"UPDATE jobs SET heartbeat_at=heartbeat_at WHERE id=? {frag}",
                           (job.id, *params))
        self._require(cur, "checkpoint: lease lost")
        conn.execute(
            "UPDATE docs SET pages_done=?, chunks_done=? WHERE doc_hash=?",
            (pages_done, chunks_done, job.doc_hash))

    def record_fact(self, doc_hash: str, chunk_ix: int, fact_id: int | None, page: int) -> None:
        self._conn().execute(
            "INSERT OR IGNORE INTO doc_facts(doc_hash,chunk_ix,fact_id,page) "
            "VALUES(?,?,?,?)", (doc_hash, chunk_ix, fact_id, page))

    def delete_fact_row(self, doc_hash: str, chunk_ix: int) -> None:
        self._conn().execute(
            "DELETE FROM doc_facts WHERE doc_hash=? AND chunk_ix=?", (doc_hash, chunk_ix))

    def fact_rows(self, doc_hash: str) -> list[tuple[int, int | None]]:
        rows = self._conn().execute(
            "SELECT chunk_ix, fact_id FROM doc_facts WHERE doc_hash=? ORDER BY chunk_ix",
            (doc_hash,)).fetchall()
        return [(r[0], r[1]) for r in rows]

    def fact_ids(self, doc_hash: str) -> list[int]:
        return [fid for _ix, fid in self.fact_rows(doc_hash) if fid is not None]

    def pages_done(self, doc_hash: str) -> int:
        row = self._conn().execute(
            "SELECT pages_done FROM docs WHERE doc_hash=?", (doc_hash,)).fetchone()
        return int(row[0]) if row else 0

    def chunks_done(self, doc_hash: str) -> int:
        row = self._conn().execute(
            "SELECT COUNT(*) FROM doc_facts WHERE doc_hash=?", (doc_hash,)).fetchone()
        return int(row[0]) if row else 0

    def recent_docs(self, limit: int = 5) -> list[dict]:
        rows = self._conn().execute(
            "SELECT name,status,pages_done,pages_total,chunks_done FROM docs "
            "ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict:
        rows = self._conn().execute(
            "SELECT state, COUNT(*) c FROM jobs GROUP BY state").fetchall()
        return {r["state"]: r["c"] for r in rows}
