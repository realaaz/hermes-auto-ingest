"""hermes-auto-ingest: durable attachment queue -> profile facts (stage 1: PDF text).

Interactive feedback uses ctx.post_message/apost_message: one editable status
message per document on every surface (Telegram edits in place, Desktop/TUI
show a keyed notice, classic CLI queues a notice line). No capability grant
is needed: a post can only reach the conversation that invoked the plugin.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import time
from pathlib import Path

log = logging.getLogger("hermes_auto_ingest")

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from hermes_auto_ingest.extractors import SUPPORTED_SUFFIXES  # noqa: E402
from hermes_auto_ingest.ingest import run_worker, sha256_streaming  # noqa: E402
from hermes_auto_ingest.notes import parse_attachment_paths  # noqa: E402
from hermes_auto_ingest.queue_db import QueueDB  # noqa: E402
from hermes_auto_ingest.resources import Limits  # noqa: E402

_state: dict = {"handles": {}, "last_edit": {}}
EDIT_MIN_INTERVAL_S = 10.0


def _profile_home(ctx) -> Path:
    """Real profile home via PluginState (durable, profile-scoped), env fallback."""
    try:
        return Path(ctx.state.data_dir).parents[1]
    except Exception:
        pass
    home = Path(os.environ.get("HERMES_HOME", str(Path.home() / ".hermes")))
    try:
        profile = ctx.profile_name()  # type: ignore[attr-defined]
    except Exception:
        profile = "default"
    return home if profile in ("default", "", None) else home / "profiles" / str(profile)


def _db_path(ctx) -> Path:
    return _profile_home(ctx) / "plugins" / "hermes-auto-ingest" / "queue.db"


async def _post(ctx, text: str):
    """Post an editable status message; return handle or None. Never raises."""
    try:
        if hasattr(ctx, "apost_message"):
            return await ctx.apost_message(text)
        return ctx.post_message(text)
    except Exception:
        log.debug("auto-ingest status post failed", exc_info=True)
        return None


def _edit_soon(handle, text: str) -> None:
    """Schedule an edit on the gateway loop from any thread. Never raises."""
    if handle is None:
        return
    loop = _state.get("loop")
    if loop is None:
        return

    async def _do() -> None:
        try:
            if hasattr(handle, "aedit"):
                await handle.aedit(text)
            else:
                handle.edit(text)
        except Exception:
            log.debug("auto-ingest status edit failed", exc_info=True)

    try:
        loop.call_soon_threadsafe(lambda: asyncio.ensure_future(_do()))
    except Exception:
        pass


class Notifier:
    """Worker-thread safe callbacks: started/progress/finished/failed."""

    def _maybe_edit(self, doc_hash: str, text: str, force: bool = False) -> None:
        now = time.time()
        if not force and now - _state["last_edit"].get(doc_hash, 0) < EDIT_MIN_INTERVAL_S:
            return
        _state["last_edit"][doc_hash] = now
        _edit_soon(_state["handles"].get(doc_hash), text)

    def started(self, job) -> None:
        self._maybe_edit(job.doc_hash,
                         f"⏳ Индексирую документ: {Path(job.path).name}", force=True)

    def progress(self, job, pages_done: int, pages_total: int, chunks: int) -> None:
        self._maybe_edit(
            job.doc_hash,
            f"⏳ {Path(job.path).name}: страница {pages_done}/{pages_total}, "
            f"фрагментов {chunks}")

    def finished(self, job, status: str) -> None:
        self._maybe_edit(
            job.doc_hash,
            f"✅ Готово: {Path(job.path).name} ({status}). "
            "Спрашивайте в любом чате этого профиля.", force=True)

    def failed(self, job, error: str) -> None:
        self._maybe_edit(
            job.doc_hash,
            f"⚠️ Документ не обработан: {Path(job.path).name}. Повтор по расписанию.", force=True)


def _find_holographic_module(suffix: str):
    """Find an already-loaded holographic plugin submodule by file path."""
    for mod in list(sys.modules.values()):
        try:
            f = getattr(mod, "__file__", "") or ""
        except Exception:
            continue
        if f.endswith(suffix):
            return mod
    return None


class FactWriter:
    """Write facts through Holographic's own MemoryStore (shared singleton
    per profile DB). The fact_store tool is registered per agent session and
    is invisible to plugin-scope dispatch ('Unknown tool'), so the tool path
    cannot be used from a background worker. Screening (_fact_problem) is
    reused when the loaded module is available."""

    def __init__(self, ctx):
        self._ctx = ctx
        self._store = None
        self._screen = None

    def _load(self):
        if self._store is not None:
            return
        mod = _find_holographic_module("holographic/store.py")
        if mod is None:
            import importlib

            pkg_dir = _profile_home(self._ctx) / "plugins" / "holographic"
            import importlib.util

            spec = importlib.util.spec_from_file_location(
                "holographic_pkg", pkg_dir / "__init__.py",
                submodule_search_locations=[str(pkg_dir)])
            pkg = importlib.util.module_from_spec(spec)
            sys.modules["holographic_pkg"] = pkg
            spec.loader.exec_module(pkg)
            mod = importlib.import_module("holographic_pkg.store")
        self._store = mod.MemoryStore(self._db_path())
        screen = _find_holographic_module("holographic/screen.py")
        self._screen = getattr(screen, "_fact_problem", None) if screen else None

    def _db_path(self) -> Path:
        return _profile_home(self._ctx) / "memory_store.db"

    def __call__(self, tool: str, args: dict):
        from hermes_auto_ingest.ingest import ChunkRejected

        self._load()
        action = args.get("action")
        if action == "add":
            content = args["content"]
            if self._screen is not None:
                problem = self._screen(content)
                if problem:
                    raise ChunkRejected(problem)
            tags = ",".join(args.get("keywords") or [])
            fid, _created = self._store.add_fact_status(
                content, category="general", tags=tags,
                entities=args.get("entities") or (),
                valid_from=args.get("valid_from"), trust=0.35)
            return f'{{"fact_id": {fid}, "status": "added"}}'
        if action == "forget":
            fid = int(args["fact_id"])
            try:
                self._store.forget_fact(fid)
            except Exception:
                self._store.remove_fact(fid)
            return f'{{"fact_id": {fid}, "status": "forgotten"}}'
        raise RuntimeError(f"FactWriter: unsupported action {action!r}")


def _ensure_worker(ctx):
    if _state.get("task") is not None:
        return
    db = QueueDB(_db_path(ctx))
    limits = Limits()
    dispatch = FactWriter(ctx)
    try:
        concurrency = int(ctx.get_config("concurrency", 1) or 1)
    except Exception:
        concurrency = 1
    coro = run_worker(db, dispatch, limits, str(Path.home()), notifier=Notifier(),
                      concurrency=concurrency)
    try:
        _state["loop"] = asyncio.get_running_loop()
    except RuntimeError:
        _state["loop"] = None
    try:
        _state["task"] = ctx.spawn_task(coro)  # supervised; cancelled on unload
    except Exception:
        _state["task"] = asyncio.get_running_loop().create_task(coro)
    _state["db"] = db


def _ingest_command(raw_args: str = "") -> str:
    db = _state.get("db")
    if db is None:
        return "auto-ingest: очередь ещё не инициализирована."
    stats = db.stats()
    lines = [f"auto-ingest очередь: {stats or 'пусто'}"]
    for d in db.recent_docs(5):
        lines.append(
            f"- {d['name']}: {d['status']}, страниц {d['pages_done']}/{d['pages_total']}, "
            f"фрагментов {d['chunks_done']}")
    return "\n".join(lines)


def register(ctx):
    async def on_post_llm_call(**kwargs):
        try:
            refs = parse_attachment_paths(kwargs.get("user_message") or "")
            if not refs:
                return
            _ensure_worker(ctx)
            try:
                from tools.registry import current_session_tool_scope

                _state["tool_scope"] = current_session_tool_scope()
            except Exception:
                pass
            db: QueueDB = _state["db"]
            for ref in refs:
                p = Path(ref.path)
                if p.suffix.lower() not in SUPPORTED_SUFFIXES or not p.is_file():
                    continue
                try:
                    st = p.stat()
                except OSError:
                    continue
                doc_hash = sha256_streaming(ref.path)
                ok = db.enqueue(doc_hash=doc_hash, path=ref.path, size_bytes=st.st_size,
                                session_id=kwargs.get("session_id"),
                                platform=kwargs.get("platform"), mtime=st.st_mtime)
                if ok and doc_hash not in _state["handles"]:
                    _state["handles"][doc_hash] = await _post(
                        ctx, f"📥 В очереди на индексацию: {p.name} "
                             f"({st.st_size // 1024} КБ). Статус: /ingest")
        except Exception:
            log.exception("auto-ingest hook failed")

    ctx.register_hook("post_llm_call", on_post_llm_call)
    try:
        ctx.register_command("ingest", _ingest_command,
                             description="Статус очереди auto-ingest",
                             args_hint="<status>")
    except Exception:
        log.debug("auto-ingest slash command registration failed", exc_info=True)
    # Drain jobs left pending by a previous gateway run, if a loop is live now.
    try:
        _ensure_worker(ctx)
    except Exception:
        pass  # no running loop at load time: first hook will spawn the worker
