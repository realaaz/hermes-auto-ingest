import pymupdf
import pytest

from hermes_auto_ingest.ingest import process_job, sha256_streaming
from hermes_auto_ingest.queue_db import QueueDB
from hermes_auto_ingest.resources import Limits


class FakeDispatch:
    def __init__(self):
        self.facts = []
        self.next_id = 2000

    def __call__(self, tool, args):
        self.next_id += 1
        self.facts.append(args)
        return f'{{"fact_id": {self.next_id}}}'


def run_file(db, path):
    h = sha256_streaming(str(path))
    assert db.enqueue(doc_hash=h, path=str(path), size_bytes=path.stat().st_size,
                      session_id="t", platform="test", mtime=path.stat().st_mtime)
    job = db.claim_next()
    fake = FakeDispatch()
    status = process_job(job, db, fake, Limits(), str(path.parent))
    return status, "\n".join(f["content"] for f in fake.facts), fake


def test_docx_text_and_table(tmp_path):
    from docx import Document

    d = Document()
    d.add_paragraph("Docx unique alpha token.")
    t = d.add_table(rows=2, cols=2)
    t.cell(0, 0).text = "Item"
    t.cell(0, 1).text = "Sum"
    t.cell(1, 0).text = "Widget"
    t.cell(1, 1).text = "4242"
    p = tmp_path / "a.docx"
    d.save(str(p))
    db = QueueDB(tmp_path / "q.db")
    status, text, _ = run_file(db, p)
    assert status == "done"
    assert "Docx unique alpha token." in text
    assert "| 4242 |" in text or "4242" in text
    db.close()


def test_xlsx_and_csv_tables(tmp_path):
    from openpyxl import Workbook

    wb = Workbook()
    ws = wb.active
    ws.append(["Name", "Qty"])
    ws.append(["Gadget", 77])
    p = tmp_path / "a.xlsx"
    wb.save(str(p))
    db = QueueDB(tmp_path / "q.db")
    status, text, _ = run_file(db, p)
    assert status == "done" and "Gadget" in text and "77" in text

    c = tmp_path / "b.csv"
    c.write_text("Name,Qty\nSprocket,55\n", encoding="utf-8")
    status, text, _ = run_file(db, c)
    assert status == "done" and "Sprocket" in text
    db.close()


def test_pptx_and_md(tmp_path):
    from pptx import Presentation
    from pptx.util import Inches

    prs = Presentation()
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    tb = slide.shapes.add_textbox(Inches(1), Inches(1), Inches(4), Inches(1))
    tb.text_frame.text = "Pptx slide token omega."
    p = tmp_path / "a.pptx"
    prs.save(str(p))
    db = QueueDB(tmp_path / "q.db")
    status, text, _ = run_file(db, p)
    assert status == "done" and "Pptx slide token omega." in text

    m = tmp_path / "a.md"
    m.write_text("# Title\n\nMarkdown token zeta paragraph.\n", encoding="utf-8")
    status, text, _ = run_file(db, m)
    assert status == "done" and "Markdown token zeta" in text
    db.close()


def test_pdf_table_and_link(tmp_path):
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), "Table page intro token.")
    # draw a simple table with lines + cell texts so find_tables sees it
    x0, y0, cw, ch = 72, 150, 150, 30
    for r in range(3):
        page.draw_rect(pymupdf.Rect(x0, y0 + r * ch, x0 + 2 * cw, y0 + (r + 1) * ch))
    page.draw_line(pymupdf.Point(x0 + cw, y0), pymupdf.Point(x0 + cw, y0 + 3 * ch))
    cells = [["Item", "Sum"], ["Bolt", "1313"], ["Nut", "99"]]
    for r, row in enumerate(cells):
        for c, val in enumerate(row):
            page.insert_text((x0 + 10 + c * cw, y0 + 20 + r * ch), val, fontsize=11)
    page.insert_link({"kind": pymupdf.LINK_URI, "from": pymupdf.Rect(72, 300, 300, 320),
                      "uri": "https://example.com/spec"})
    p = tmp_path / "tbl.pdf"
    doc.save(str(p))
    doc.close()
    db = QueueDB(tmp_path / "q.db")
    status, text, fake = run_file(db, p)
    assert status == "done"
    assert "1313" in text
    assert "example.com/spec" in text  # link preserved in chunk footer
    assert any("type:table" in f["content"] for f in fake.facts)
    db.close()


def test_pdf_scanned_page_ocr(tmp_path):
    # render text to an image, embed as full-page scanned page
    src = pymupdf.open()
    sp = src.new_page()
    sp.insert_text((72, 200), "Scanned invoice token OCRMECANUM .", fontsize=20)
    pix = sp.get_pixmap(dpi=150)
    img_bytes = pix.tobytes("png")
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_image(pymupdf.Rect(0, 0, 612, 792), stream=img_bytes)
    p = tmp_path / "scan.pdf"
    doc.save(str(p))
    doc.close()
    db = QueueDB(tmp_path / "q.db")
    status, text, fake = run_file(db, p)
    assert status == "done"
    assert "OCRMECANUM" in text.replace(" ", "") or "OCRMECANUM" in text
    db.close()
