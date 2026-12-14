import time

from hermes_auto_ingest.notes import parse_attachment_paths
from hermes_auto_ingest.queue_db import QueueDB


def test_parse_all_gateway_variants():
    samples = [
        "[The user sent a document: 'a.pdf'. It is saved at: /x/a.pdf. Its text is not inlined here.]",
        "[The user sent a text document: 'b.txt'. Its content has been included below. The file is also saved at: /x/b.txt]",
        "[The user sent a text document: 'c.txt'. It is saved at: /x/c.txt. Its content is not inlined here.]",
        "[document 'd.pdf' saved at: /x/d.pdf]",
    ]
    got = []
    for s in samples:
        got += [r.path for r in parse_attachment_paths(s)]
    assert got == ["/x/a.pdf", "/x/b.txt", "/x/c.txt", "/x/d.pdf"]
    assert parse_attachment_paths("plain chat, no files") == []


def test_queue_small_first_dedup_and_reclaim(tmp_path):
    db = QueueDB(tmp_path / "q.db", lease_s=0.2)
    assert db.enqueue(doc_hash="h-big", path="/x/big.pdf", size_bytes=10_000,
                      session_id="s1", platform="telegram", mtime=1.0) == "queued"
    assert db.enqueue(doc_hash="h-small", path="/x/small.pdf", size_bytes=10,
                      session_id="s1", platform="telegram", mtime=1.0) == "queued"
    assert db.enqueue(doc_hash="h-small", path="/x/small.pdf", size_bytes=10,
                      session_id="s1", platform="telegram", mtime=1.0) == "duplicate"
    job = db.claim_next()
    assert job.doc_hash == "h-small"  # smallest first
    assert job.owner_token
    assert db.claim_next().doc_hash == "h-big"
    # stale lease reclaim after crash
    time.sleep(0.3)
    assert db.reclaim_stale() == 2
    assert db.stats()["pending"] == 2
    db.close()


def test_backpressure_and_retry_backoff(tmp_path):
    db = QueueDB(tmp_path / "q.db", max_pending=1)
    assert db.enqueue(doc_hash="a", path="/x/a.pdf", size_bytes=5,
                      session_id=None, platform=None, mtime=None) == "queued"
    assert db.enqueue(doc_hash="b", path="/x/b.pdf", size_bytes=5,
                      session_id=None, platform=None, mtime=None) == "backpressure"
    job = db.claim_next()
    db.fail(job, "boom")
    row = db.conn.execute(
        "SELECT state, next_retry_at, last_error FROM jobs WHERE id=?", (job.id,)).fetchone()
    assert row["state"] == "pending"
    assert row["next_retry_at"] > time.time()
    assert row["last_error"] == "boom"
    db.close()


def test_lease_fencing_and_poison_deadletter(tmp_path):
    import pytest

    from hermes_auto_ingest.queue_db import LeaseLost

    db = QueueDB(tmp_path / "q.db", lease_s=0.2, max_attempts=2)
    db.enqueue(doc_hash="z", path="/x/z.pdf", size_bytes=5,
               session_id=None, platform=None, mtime=None)
    job_a = db.claim_next()
    time.sleep(0.3)
    db.reclaim_stale()
    db.conn.execute("UPDATE jobs SET next_retry_at=0")  # simulate backoff elapsed
    job_b = db.claim_next()
    assert job_b is not None and job_b.owner_token != job_a.owner_token
    with pytest.raises(LeaseLost):
        db.heartbeat(job_a)
    with pytest.raises(LeaseLost):
        db.checkpoint(job_a, 1, 1)
    with pytest.raises(LeaseLost):
        db.finish(job_a, "done", 1)
    # poison: exhaust attempts, let lease expire, reclaim must dead-letter
    db.conn.execute("UPDATE jobs SET attempts=2 WHERE id=?", (job_b.id,))
    time.sleep(0.3)
    db.reclaim_stale()
    assert db.stats().get("failed") == 1
    assert db.claim_next() is None
    db.close()
