"""Paragraph chunking with overlap; page boundaries are never crossed."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Chunk:
    text: str
    page: int  # 1-based
    index_in_page: int


def _hard_split(text: str, size: int) -> list[str]:
    out: list[str] = []
    while len(text) > size:
        cut = text.rfind(" ", 0, size)
        if cut < size // 3:
            cut = size
        out.append(text[:cut].strip())
        text = text[cut:].strip()
    if text:
        out.append(text)
    return out


def chunk_page(text: str, page: int, *, target: int = 1000, overlap: int = 150) -> list[Chunk]:
    paras = [p.strip() for p in text.split("\n\n") if p.strip()]
    if not paras:
        stripped = text.strip()
        return [Chunk(t, page, i) for i, t in enumerate(_hard_split(stripped, target))] if stripped else []

    chunks: list[str] = []
    cur = ""
    for para in paras:
        if len(para) > target:
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.extend(_hard_split(para, target))
            continue
        if cur and len(cur) + 1 + len(para) > target:
            chunks.append(cur)
            tail = cur[-overlap:] if overlap else ""
            cur = (tail + "\n" + para).strip() if tail else para
        else:
            cur = (cur + "\n" + para).strip() if cur else para
    if cur:
        chunks.append(cur)
    return [Chunk(t, page, i) for i, t in enumerate(chunks) if t.strip()]
