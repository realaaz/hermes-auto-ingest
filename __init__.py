"""hermes-auto-ingest: durable attachment queue -> profile facts (stage 1: PDF text)."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path

log = logging.getLogger("hermes_auto_ingest")

# Plugin root may be loaded from ~/.hermes/plugins/hermes-auto-ingest; make the
# bundled package importable regardless of the loader's sys.path handling.
_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from hermes_auto_ingest.ingest import run_worker, sha256_streaming  # noqa: E402
from hermes_auto_ingest.notes import parse_attachment_paths  # noqa: E402
from hermes_auto_ingest.queue_db import QueueDB  # noqa: E402
from hermes_auto_ingest.resources import Limits  # noqa: E402

_state: dict = {}


def _db_path(ctx) -> Path:
    home = Path(os.environ.get("HERMES_HOME", str(Path.home() / ".hermes")))
    try:
        profile = ctx.profile_name()  # type: ignore[attr-defined]
    except Exception:
        profile = "default"
    base = home if profile in ("default", "", None) else home / "profiles" / str(profile)
    return base / "plugins" / "hermes-auto-ingest" / "queue.db"


def _ensure_worker(ctx):
    if _state.get("task") is not None:
        return
    db = QueueDB(_db_path(ctx))
    limits = Limits()

    def dispatch(tool: str, args: dict):
        return ctx.dispatch_tool(tool, args)

    watch = str(Path.home())
    coro = run_worker(db, dispatch, limits, watch)
    try:
        _state["task"] = ctx.spawn_task(coro)  # supervised; cancelled on unload
    except Exception:
        _state["task"] = asyncio.get_running_loop().create_task(coro)
    _state["db"] = db


def register(ctx):
    def on_post_llm_call(**kwargs):
        try:
            refs = parse_attachment_paths(kwargs.get("user_message") or "")
            if not refs:
                return
            _ensure_worker(ctx)
            db: QueueDB = _state["db"]
            for ref in refs:
                p = Path(ref.path)
                if p.suffix.lower() != ".pdf" or not p.is_file():
                    continue
                try:
                    st = p.stat()
                except OSError:
                    continue
                doc_hash = sha256_streaming(ref.path)
                db.enqueue(doc_hash=doc_hash, path=ref.path, size_bytes=st.st_size,
                           session_id=kwargs.get("session_id"),
                           platform=kwargs.get("platform"), mtime=st.st_mtime)
        except Exception:
            log.exception("auto-ingest hook failed")

    ctx.register_hook("post_llm_call", on_post_llm_call)
