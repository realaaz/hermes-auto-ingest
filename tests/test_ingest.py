import pymupdf

from hermes_auto_ingest.chunker import chunk_page
from hermes_auto_ingest.ingest import process_job, sha256_streaming
from hermes_auto_ingest.queue_db import QueueDB
from hermes_auto_ingest.resources import Limits


def make_pdf(path, pages=20):
    doc = pymupdf.open()
    for i in range(pages):
        page = doc.new_page()
        body = (f"Page {i + 1} marker token-{i + 1}. " +
                ("Alpha bravo charlie delta echo foxtrot. " * 40))
        page.insert_text((72, 72), body[:900], fontsize=9)
        page.insert_textbox(pymupdf.Rect(72, 200, 520, 400),
                            "Second paragraph with invoice total 12345 EUR. " * 8,
                            fontsize=9)
    doc.save(str(path))
    doc.close()


class FakeDispatch:
    def __init__(self):
        self.facts = []
        self.next_id = 1000

    def __call__(self, tool, args):
        assert tool == "fact_store"
        self.next_id += 1
        self.facts.append(args)
        return f'{{"fact_id": {self.next_id}}}'


def test_chunker_overlap_and_pages():
    chunks = chunk_page("Para one sentence. " * 80 + "\n\n" + "Para two. " * 80, 3)
    assert chunks and all(c.page == 3 for c in chunks)
    assert len(chunks) >= 2


def test_end_to_end_pdf_and_dedup(tmp_path):
    pdf = tmp_path / "sample.pdf"
    make_pdf(pdf, pages=20)
    db = QueueDB(tmp_path / "q.db")
    h = sha256_streaming(str(pdf))
    assert db.enqueue(doc_hash=h, path=str(pdf), size_bytes=pdf.stat().st_size,
                      session_id="sess-1", platform="desktop", mtime=pdf.stat().st_mtime) == "queued"
    job = db.claim_next()
    fake = FakeDispatch()
    status = process_job(job, db, fake, Limits(), str(tmp_path))
    assert status == "done"
    assert len(fake.facts) >= 20
    assert all(f["content"].startswith("[doc:") for f in fake.facts)
    assert all(len(f["content"]) <= 1000 for f in fake.facts)  # holographic fact limit
    assert any("token-7" in f["content"] for f in fake.facts)
    # second enqueue of same file: door shut, no new facts
    assert db.enqueue(doc_hash=h, path=str(pdf), size_bytes=pdf.stat().st_size,
                          session_id="sess-2", platform="desktop", mtime=None) == "duplicate"
    assert db.pages_done(h) == 20
    db.close()
