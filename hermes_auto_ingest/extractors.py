"""Segment extractors per format. A segment is one page-ish unit:
(page, kind, text, links). Memory stays bounded: generators only."""

from __future__ import annotations

import csv
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Segment:
    page: int
    kind: str  # text | table | image | ocr
    text: str
    links: tuple[str, ...] = ()


def ocr_bytes(data: bytes, *, langs: str = "eng", timeout: int = 60) -> str:
    try:
        r = subprocess.run(
            ["tesseract", "stdin", "stdout", "-l", langs],
            input=data, capture_output=True, timeout=timeout)
        return r.stdout.decode("utf-8", "ignore").strip()
    except Exception:
        return ""


# ---------------------------------------------------------------- PDF ------
def _md_table(rows: list[list[str]]) -> str:
    def esc(c: str) -> str:
        return " ".join((c or "").split()).replace("|", "\\|")

    if not rows:
        return ""
    width = max(len(r) for r in rows)
    rows = [(list(r) + [""] * width)[:width] for r in rows]
    out = ["| " + " | ".join(esc(c) for c in rows[0]) + " |",
           "|" + "---|" * width]
    out += ["| " + " | ".join(esc(c) for c in r) + " |" for r in rows[1:]]
    return "\n".join(out)


def pdf_segments(path: str, *, ocr: bool = True, skip_before: int = 0,
                 max_images_per_page: int = 4) -> Iterator[Segment]:
    import pymupdf

    doc = pymupdf.open(path)
    try:
        for idx in range(doc.page_count):
            page_no = idx + 1
            if page_no <= skip_before:
                continue
            page = doc.load_page(idx)
            links = tuple(l.get("uri", "") for l in page.get_links() if l.get("uri"))

            table_rects = []
            tables: list[list[list[str]]] = []
            try:
                found = page.find_tables()
                for t in found.tables:
                    table_rects.append(t.bbox)
                    tables.append([[c or "" for c in row] for row in t.extract()])
            except Exception:
                tables = []

            blocks = []
            for b in page.get_text("blocks"):  # x0,y0,x1,y1,text,...
                bx0, by0, bx1, by1, btext = b[0], b[1], b[2], b[3], b[4]
                inside = False
                for (tx0, ty0, tx1, ty1) in table_rects:
                    if bx0 >= tx0 - 2 and by0 >= ty0 - 2 and bx1 <= tx1 + 2 and by1 <= ty1 + 2:
                        inside = True
                        break
                if not inside and btext.strip():
                    blocks.append((by0, bx0, btext.strip()))
            blocks.sort()
            text = "\n\n".join(b[2] for b in blocks)

            if text.strip():
                yield Segment(page_no, "text", text, links)
            for rows in tables:
                md = _md_table(rows)
                if md:
                    yield Segment(page_no, "table", md, links)

            if not ocr:
                continue
            if not text.strip() and not tables:
                # scanned page: render whole page and OCR it
                try:
                    pix = page.get_pixmap(dpi=200)
                    txt = ocr_bytes(pix.tobytes("png"))
                    if txt:
                        yield Segment(page_no, "ocr", txt, links)
                except Exception:
                    pass
                continue
            for img in page.get_images(full=True)[:max_images_per_page]:
                try:
                    xref = img[0]
                    info = doc.extract_image(xref)
                    txt = ocr_bytes(info["image"]) if info.get("image") else ""
                    if txt:
                        yield Segment(page_no, "image", txt, links)
                except Exception:
                    continue
    finally:
        doc.close()


def pdf_page_count(path: str) -> int:
    import pymupdf

    with pymupdf.open(path) as doc:
        return int(doc.page_count)


# ---------------------------------------------------------------- DOCX -----
def docx_segments(path: str) -> Iterator[Segment]:
    from docx import Document

    doc = Document(path)
    for para in doc.paragraphs:
        if para.text.strip():
            yield Segment(1, "text", para.text.strip())
    for i, table in enumerate(doc.tables, start=1):
        rows = [[c.text for c in row.cells] for row in table.rows]
        md = _md_table(rows)
        if md:
            yield Segment(1 + i, "table", md)


# ---------------------------------------------------------------- XLSX -----
def xlsx_segments(path: str) -> Iterator[Segment]:
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    try:
        for si, ws in enumerate(wb.worksheets, start=1):
            buf: list[list[str]] = []
            for row in ws.iter_rows(values_only=True):
                buf.append(["" if c is None else str(c) for c in row])
                if len(buf) >= 50:
                    yield Segment(si, "table", _md_table(buf))
                    buf = [buf[0]] if buf else []  # repeat header
            if buf:
                yield Segment(si, "table", _md_table(buf))
    finally:
        wb.close()


# ---------------------------------------------------------------- PPTX -----
def pptx_segments(path: str) -> Iterator[Segment]:
    from pptx import Presentation

    prs = Presentation(path)
    for si, slide in enumerate(prs.slides, start=1):
        texts: list[str] = []
        for shape in slide.shapes:
            if shape.has_table:
                rows = [[c.text for c in r.cells] for r in shape.table.rows]
                md = _md_table(rows)
                if md:
                    texts.append(md)
            elif shape.has_text_frame and shape.text.strip():
                texts.append(shape.text.strip())
        if texts:
            yield Segment(si, "text", "\n\n".join(texts))


# ---------------------------------------------------------------- text -----
def text_segments(path: str, *, chunk_chars: int = 8000) -> Iterator[Segment]:
    buf = ""
    page = 1
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            buf += line
            if len(buf) >= chunk_chars:
                yield Segment(page, "text", buf.strip())
                page += 1
                buf = ""
    if buf.strip():
        yield Segment(page, "text", buf.strip())


def csv_segments(path: str, *, rows_per_segment: int = 50) -> Iterator[Segment]:
    page = 1
    buf: list[list[str]] = []
    header: list[str] | None = None
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        for row in csv.reader(fh):
            if header is None:
                header = row
                buf = [row]
                continue
            buf.append(row)
            if len(buf) >= rows_per_segment:
                yield Segment(page, "table", _md_table(buf))
                page += 1
                buf = [header]
    if buf:
        yield Segment(page, "table", _md_table(buf))


SUPPORTED_SUFFIXES = {".pdf", ".docx", ".xlsx", ".pptx", ".md", ".markdown", ".txt", ".csv"}


def iter_segments(path: str, *, ocr: bool = True, skip_before: int = 0) -> Iterator[Segment]:
    suffix = Path(path).suffix.lower()
    if suffix == ".pdf":
        yield from pdf_segments(path, ocr=ocr, skip_before=skip_before)
    elif suffix == ".docx":
        yield from docx_segments(path)
    elif suffix == ".xlsx":
        yield from xlsx_segments(path)
    elif suffix == ".pptx":
        yield from pptx_segments(path)
    elif suffix == ".csv":
        yield from csv_segments(path)
    elif suffix in (".md", ".markdown", ".txt"):
        yield from text_segments(path)
    else:
        raise ValueError(f"unsupported format: {suffix}")
