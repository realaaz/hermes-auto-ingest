"""Ingest worker: hash -> batched pages -> chunks -> facts -> checkpoint."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from .chunker import chunk_page
from .extractors import iter_segments, pdf_page_count
from .queue_db import Job, LeaseLost, QueueDB
from .resources import Limits

log = logging.getLogger("hermes_auto_ingest")

MAX_FILE_BYTES = 512 << 20
MAX_PAGES = 10_000
MAX_CHUNKS = 30_000
MAX_CHARS = 30_000_000
BATCH_PAGES = 10


def sha256_streaming(path: str, block: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            data = fh.read(block)
            if not data:
                break
            h.update(data)
    return h.hexdigest()


def _fact_id_from(raw: Any) -> int | None:
    """Strict JSON parse only - a guessed id must never feed rollback deletes."""
    text = raw if isinstance(raw, str) else json.dumps(raw, default=str)
    try:
        obj = json.loads(text)
    except Exception:
        return None
    if isinstance(obj, dict):
        for key in ("fact_id", "id"):
            v = obj.get(key)
            if isinstance(v, int):
                return v
        inner = obj.get("result") or obj.get("content")
        if isinstance(inner, str):
            return _fact_id_from(inner)
    return None


class ChunkRejected(Exception):
    """One chunk failed screening; skip it, keep the document going."""


def _check_dispatch(raw: Any) -> None:
    """A fact_store refusal must fail the job loudly, never checkpoint as done."""
    text = raw if isinstance(raw, str) else json.dumps(raw, default=str)
    text = text.replace('\\"', '"')  # unwrap nested result envelopes
    if '"error"' in text or "Unknown tool" in text or text.strip().startswith("Error"):
        raise RuntimeError(f"fact_store dispatch refused: {text[:300]}")


def wait_while_paused(db: QueueDB, limits: Limits, watch: str, job: Job) -> None:
    while True:
        reason = limits.pause_reason(watch)
        if reason is None:
            return
        log.warning("ingest paused (%s)", reason)
        db.heartbeat(job)
        time.sleep(5)


def process_job(job: Job, db: QueueDB, dispatch, limits: Limits,
                watch_path: str, on_progress=None) -> str:
    """dispatch(tool, args) -> tool result (str|dict). Returns doc status."""
    path = Path(job.path)
    if not path.is_file():
        raise FileNotFoundError(job.path)
    size = path.stat().st_size
    if size > MAX_FILE_BYTES:
        raise ValueError(f"file too large: {size} bytes")
    suffix = path.suffix.lower()
    total_pages = pdf_page_count(job.path) if suffix == ".pdf" else 0
    if total_pages > MAX_PAGES:
        raise ValueError(f"too many pages: {total_pages}")

    doc_hash = job.doc_hash
    short = doc_hash[:16]
    mtime = path.stat().st_mtime
    # Store rejects future valid_from (its "today" is UTC); clamp across midnight boundaries.
    valid_from = min(date.fromtimestamp(mtime), datetime.now(timezone.utc).date()).isoformat()
    stem = path.stem[:40] or "document"
    done_pages = db.pages_done(doc_hash)
    chunk_ix = db.chunks_done(doc_hash)
    chars = 0
    partial = False
    cur_page: int | None = None
    max_page_seen = done_pages

    def checkpoint(page_done: int) -> None:
        db.checkpoint(job, page_done, chunk_ix)
        if on_progress is not None:
            on_progress(page_done, total_pages, chunk_ix)

    skip_before = done_pages if suffix == ".pdf" else 0
    for seg in iter_segments(job.path, skip_before=skip_before):
        page_no = seg.page
        if page_no <= done_pages:
            continue  # checkpoint: page already written before a crash
        if cur_page is not None and page_no != cur_page:
            checkpoint(cur_page)
        if page_no != cur_page:
            wait_while_paused(db, limits, watch_path, job)
            cur_page = page_no
        max_page_seen = max(max_page_seen, page_no)
        chars += len(seg.text)
        link_note = ("\nLinks: " + ", ".join(seg.links[:20]))[:110] if seg.links else ""
        for ch in chunk_page(seg.text, page_no, target=780, overlap=120):
            if chunk_ix >= MAX_CHUNKS or chars > MAX_CHARS:
                partial = True
                break
            total_txt = str(total_pages) if total_pages else "?"
            header = (f"[doc:{short} file:{path.name} p.{page_no}/{total_txt} "
                      f"type:{seg.kind} chunk:{chunk_ix}]\n")
            content = header + ch.text + link_note
            # Holographic refuses facts over 1000 chars; header+links are budgeted above,
            # this guard keeps a future chunker change from going silent.
            if len(content) > 1000:
                content = content[:997].rstrip() + "…"
            try:
                raw = dispatch("fact_store", {
                    "action": "add",
                    "content": content,
                    "entities": [stem],
                    "keywords": [f"doc:{short}", "auto-ingest", f"type:{seg.kind}", suffix.lstrip(".")],
                    "valid_from": valid_from,
                    "origin": "inferred",
                })
            except ChunkRejected as exc:
                log.warning("chunk skipped (%s): %s", page_no, exc)
                db.record_fact(doc_hash, chunk_ix, None, page_no)
                chunk_ix += 1
                continue
            _check_dispatch(raw)
            db.record_fact(doc_hash, chunk_ix, _fact_id_from(raw), page_no)
            chunk_ix += 1
        if partial:
            break

    if cur_page is not None and not partial:
        checkpoint(cur_page)
    elif partial and cur_page is not None:
        checkpoint(cur_page)

    status = "partial" if partial else "done"
    db.finish(job, status, total_pages or max_page_seen or None)
    return status


def rollback_doc(doc_hash: str, db: QueueDB, dispatch) -> int:
    """Forget every recorded fact and clear the journal rows. Sync: safe from
    a worker thread. Rows with fact_id NULL were screened/skipped chunks -
    nothing was stored for them, so deleting the row completes rollback."""
    n = 0
    for chunk_ix, fid in db.fact_rows(doc_hash):
        if fid is not None:
            try:
                dispatch("fact_store", {"action": "forget", "fact_id": fid})
                n += 1
            except Exception:
                log.exception("rollback fact %s failed", fid)
                continue
        db.delete_fact_row(doc_hash, chunk_ix)
    return n


async def _consume(db: QueueDB, dispatch, limits: Limits, watch_path: str,
                   *, should_stop=lambda: False, notifier=None) -> None:
    """One consumer loop. N consumers share one queue; claim is atomic."""
    while not should_stop():
        reason = limits.pause_reason(watch_path)
        if reason is not None:
            log.info("worker idle: %s", reason)
            await asyncio.sleep(5)
            continue
        job = db.claim_next()
        if job is None:
            await asyncio.sleep(1)
            continue
        t0 = time.time()
        try:
            if notifier is not None:
                notifier.started(job)
            progress_cb = None
            if notifier is not None and hasattr(notifier, "progress"):
                progress_cb = lambda p, t, c, j=job: notifier.progress(j, p, t, c)  # noqa: E731
            status = await asyncio.to_thread(
                process_job, job, db, dispatch, limits, watch_path, progress_cb)
            if notifier is not None:
                notifier.finished(job, status)
            log.info("job %s done status=%s in %.1fs", job.id, status, time.time() - t0)
        except LeaseLost:
            # Another worker owns this job now; never overwrite its outcome.
            log.warning("job %s lease lost, abandoning", job.id)
            continue
        except Exception as exc:  # noqa: BLE001 - worker must survive bad files
            log.exception("job %s failed", job.id)
            if notifier is not None:
                notifier.failed(job, str(exc))
            terminal = isinstance(exc, (FileNotFoundError, ValueError))
            try:
                db.fail(job, str(exc), terminal=terminal)
            except LeaseLost:
                log.warning("job %s lease lost during fail, abandoning", job.id)
                continue
            if terminal or job.attempts >= db.max_attempts:
                await asyncio.to_thread(rollback_doc, job.doc_hash, db, dispatch)


async def run_worker(db: QueueDB, dispatch, limits: Limits, watch_path: str,
                     *, should_stop=lambda: False, notifier=None,
                     concurrency: int = 1) -> None:
    """Run `concurrency` consumers (clamped 1..4) over the shared queue."""
    n = max(1, min(4, int(concurrency or 1)))
    if n == 1:
        await _consume(db, dispatch, limits, watch_path,
                       should_stop=should_stop, notifier=notifier)
        return
    tasks = [asyncio.create_task(_consume(db, dispatch, limits, watch_path,
                                          should_stop=should_stop, notifier=notifier))
             for _ in range(n)]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
