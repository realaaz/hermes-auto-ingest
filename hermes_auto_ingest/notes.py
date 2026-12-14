"""Attachment note parsing for all gateway variants."""

from __future__ import annotations

import re
from dataclasses import dataclass

# Variant A/B: built by gateway.run._build_document_context_note
_RE_SENT = re.compile(
    r"\[The user sent (?:a document|a text document):\s*'[^']*'\.\s*"
    r"(?:Its content has been included below\.\s*)?"
    r"(?:The file is also saved at:|It is saved at:)\s*(?P<path>[^\]]+?)\]",
)
# Variant C: platforms/base Attachment.context_note -> [document 'x' saved at: path]
_RE_KIND = re.compile(
    r"\[(?:document|image|video|audio)\s+'[^']*'\s+saved at:\s*(?P<path>[^\]]+?)\]"
)


@dataclass(frozen=True)
class AttachmentRef:
    path: str


def parse_attachment_paths(message: str) -> list[AttachmentRef]:
    if not message:
        return []
    paths: list[str] = []
    for rx in (_RE_SENT, _RE_KIND):
        for m in rx.finditer(message):
            p = m.group("path").strip()
            # Cut trailing gateway sentences glued after the path:
            # ".../a.pdf. Its text is not inlined here." / "... Its content ..."
            p = re.split(r"\.\s+(?:Its|The|To)\b", p)[0].strip().rstrip(".")
            if p and p not in paths:
                paths.append(p)
    return [AttachmentRef(p) for p in paths]
