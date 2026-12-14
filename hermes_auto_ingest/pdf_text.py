"""PDF text extraction, page-batched (stage 1: text only)."""

from __future__ import annotations

from collections.abc import Iterator


def iter_page_batches(path: str, batch_pages: int = 10) -> Iterator[tuple[int, list[tuple[int, str, list[str]]]]]:
    """Yield (start_page_1based, [(page, text, links), ...]) without holding the file."""
    import pymupdf

    doc = pymupdf.open(path)
    try:
        total = doc.page_count
        start = 0
        while start < total:
            batch: list[tuple[int, str, list[str]]] = []
            for i in range(start, min(total, start + batch_pages)):
                page = doc.load_page(i)
                text = page.get_text("text")
                links = [l.get("uri", "") for l in page.get_links() if l.get("uri")]
                batch.append((i + 1, text, links))
            yield start + 1, batch
            start += batch_pages
    finally:
        doc.close()


def page_count(path: str) -> int:
    import pymupdf

    with pymupdf.open(path) as doc:
        return int(doc.page_count)
