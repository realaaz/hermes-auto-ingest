"""hermes-auto-ingest: durable attachment queue -> profile facts.

Interactive feedback: one editable status message per document via
ctx.post_message (sync form used from the hook thread; it schedules onto
the gateway loop). The worker runs on its own dedicated thread + event
loop, never on the hook's ephemeral loop (post_llm_call is invoked via the
sync hook dispatcher). State is keyed per profile.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
import time
from pathlib import Path

log = logging.getLogger("hermes_auto_ingest")

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from hermes_auto_ingest.extractors import SUPPORTED_SUFFIXES  # noqa: E402
from hermes_auto_ingest.ingest import MAX_FILE_BYTES, run_worker, sha256_streaming  # noqa: E402
from hermes_auto_ingest.notes import parse_attachment_paths  # noqa: E402
from hermes_auto_ingest.queue_db import QueueDB  # noqa: E402
from hermes_auto_ingest.resources import Limits  # noqa: E402

EDIT_MIN_INTERVAL_S = 10.0
_states: dict[str, dict] = {}
_states_lock = threading.Lock()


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


def _get_state(ctx) -> dict:
    key = str(_db_path(ctx))
    with _states_lock:
        st = _states.get(key)
        if st is None:
            st = {"handles": {}, "last_edit": {}, "thread": None, "db": None,
                  "worker_loop": None, "lock": threading.Lock()}
            _states[key] = st
        return st


def _post(ctx, text: str):
    """Post an editable status message (sync form, thread-safe). Never raises."""
    try:
        return ctx.post_message(text)
    except Exception:
        log.debug("auto-ingest status post failed", exc_info=True)
        return None


class Notifier:
    """Edits run on the worker thread's own loop via handle.aedit."""

    def __init__(self, state: dict):
        self._st = state

    def _edit_soon(self, handle, text: str) -> None:
        if handle is None:
            return
        loop = self._st.get("worker_loop")
        if loop is None or loop.is_closed():
            return

        async def _do() -> None:
            try:
                if hasattr(handle, "aedit"):
                    await handle.aedit(text)
                else:
                    await asyncio.to_thread(handle.edit, text)
            except Exception:
                log.debug("auto-ingest status edit failed", exc_info=True)

        try:
            loop.call_soon_threadsafe(lambda: asyncio.ensure_future(_do()))
        except Exception:
            pass

    def _maybe_edit(self, doc_hash: str, text: str, force: bool = False) -> None:
        now = time.time()
        if not force and now - self._st["last_edit"].get(doc_hash, 0) < EDIT_MIN_INTERVAL_S:
            return
        self._st["last_edit"][doc_hash] = now
        self._edit_soon(self._st["handles"].get(doc_hash), text)

    def _evict(self, doc_hash: str) -> None:
        self._st["handles"].pop(doc_hash, None)
        self._st["last_edit"].pop(doc_hash, None)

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
        self._evict(job.doc_hash)

    def failed(self, job, error: str) -> None:
        self._maybe_edit(
            job.doc_hash,
            f"⚠️ Документ не обработан: {Path(job.path).name}. Повтор по расписанию.", force=True)
        self._evict(job.doc_hash)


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
    cannot be used from a background worker. Screening is fail-closed:
    if holographic's screen module cannot be loaded, chunks are rejected
    (job dead-letters) instead of being stored unscreened."""

    def __init__(self, ctx):
        self._ctx = ctx
        self._store = None
        self._screen = None
        self._lock = threading.Lock()

    def _load(self):
        if self._store is not None:
            return
        with self._lock:
            if self._store is not None:
                return
            mod = _find_holographic_module("holographic/store.py")
            if mod is None:
                import importlib
                import importlib.util

                pkg_dir = _profile_home(self._ctx) / "plugins" / "holographic"
                spec = importlib.util.spec_from_file_location(
                    "holographic_pkg", pkg_dir / "__init__.py",
                    submodule_search_locations=[str(pkg_dir)])
                if spec is None or spec.loader is None:
                    raise RuntimeError("holographic store module not loadable")
                pkg = importlib.util.module_from_spec(spec)
                sys.modules["holographic_pkg"] = pkg
                spec.loader.exec_module(pkg)
                mod = importlib.import_module("holographic_pkg.store")
            self._store = mod.MemoryStore(self._db_path())
            screen = _find_holographic_module("holographic/screen.py")
            if screen is None:
                try:
                    import importlib

                    pkg_name = mod.__package__ or "holographic_pkg"
                    screen = importlib.import_module(f"{pkg_name}.screen")
                except Exception:
                    screen = None
            self._screen = getattr(screen, "_fact_problem", None) if screen else None

    def _db_path(self) -> Path:
        return _profile_home(self._ctx) / "memory_store.db"

    def __call__(self, tool: str, args: dict):
        from hermes_auto_ingest.ingest import ChunkRejected

        self._load()
        action = args.get("action")
        if action == "add":
            if self._screen is None:
                raise RuntimeError("fact screening unavailable (fail closed)")
            content = args["content"]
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


def _ensure_worker(ctx) -> dict:
    st = _get_state(ctx)
    thread = st.get("thread")
    if thread is not None and thread.is_alive():
        return st
    with st["lock"]:
        thread = st.get("thread")
        if thread is not None and thread.is_alive():
            return st
        if st.get("db") is None:
            st["db"] = QueueDB(_db_path(ctx))
        db = st["db"]
        try:
            concurrency = int(ctx.get_config("concurrency", 1) or 1)
        except Exception:
            concurrency = 1

        def _thread_main() -> None:
            async def _loop_main() -> None:
                st["worker_loop"] = asyncio.get_running_loop()
                await run_worker(db, FactWriter(ctx), Limits(), str(Path.home()),
                                 notifier=Notifier(st), concurrency=concurrency)

            try:
                asyncio.run(_loop_main())
            except Exception:
                log.exception("auto-ingest worker thread exited")

        t = threading.Thread(target=_thread_main, name="hermes-auto-ingest",
                             daemon=True)
        t.start()
        st["thread"] = t
    return st


def register(ctx):
    def _ingest_command(raw_args: str = "") -> str:
        st = _ensure_worker(ctx)
        db = st["db"]
        stats = db.stats()
        lines = [f"auto-ingest очередь: {stats or 'пусто'}"]
        for d in db.recent_docs(5):
            lines.append(
                f"- {d['name']}: {d['status']}, страниц {d['pages_done']}/{d['pages_total']}, "
                f"фрагментов {d['chunks_done']}")
        return "\n".join(lines)

    def on_post_llm_call(**kwargs):
        # Sync hook: post_llm_call is dispatched via the sync invoke_hook on a
        # worker thread with an ephemeral loop. Never await gateway APIs here;
        # ctx.post_message is thread-safe and schedules onto the gateway loop.
        try:
            refs = parse_attachment_paths(kwargs.get("user_message") or "")
            if not refs:
                return
            st = _ensure_worker(ctx)
            db: QueueDB = st["db"]
            home = _profile_home(ctx).resolve()
            for ref in refs:
                p = Path(ref.path)
                if p.suffix.lower() not in SUPPORTED_SUFFIXES or not p.is_file():
                    continue
                try:
                    resolved = p.resolve()
                except OSError:
                    continue
                if home not in resolved.parents and resolved != home:
                    log.warning("auto-ingest: path outside profile home rejected: %s", resolved)
                    continue
                try:
                    stt = p.stat()
                except OSError:
                    continue
                if stt.st_size > MAX_FILE_BYTES:
                    handle = _post(ctx, f"⚠️ Файл слишком большой для индексации: {p.name}")
                    continue
                doc_hash = asyncio.run(asyncio.to_thread(sha256_streaming, str(resolved)))
                result = db.enqueue(doc_hash=doc_hash, path=str(resolved),
                                    size_bytes=stt.st_size,
                                    session_id=kwargs.get("session_id"),
                                    platform=kwargs.get("platform"), mtime=stt.st_mtime)
                if result == "queued" and doc_hash not in st["handles"]:
                    st["handles"][doc_hash] = _post(
                        ctx, f"📥 В очереди на индексацию: {p.name} "
                             f"({stt.st_size // 1024} КБ). Статус: /ingest")
                elif result == "backpressure":
                    _post(ctx, f"⏸ Очередь индексации полна, файл позже: {p.name}. "
                               "Статус: /ingest")
        except Exception:
            log.exception("auto-ingest hook failed")

    ctx.register_hook("post_llm_call", on_post_llm_call)
    try:
        ctx.register_command("ingest", _ingest_command,
                             description="Статус очереди auto-ingest",
                             args_hint="<status>")
    except Exception:
        log.debug("auto-ingest slash command registration failed", exc_info=True)
    # Start the worker now if possible so pending jobs drain after a restart.
    # The worker lives on its own thread, so no gateway loop is needed here.
    try:
        _ensure_worker(ctx)
    except Exception:
        log.debug("auto-ingest worker start at register failed", exc_info=True)
