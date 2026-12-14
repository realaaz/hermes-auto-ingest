import asyncio
import importlib.util
from pathlib import Path

import pymupdf

ROOT = Path(__file__).resolve().parents[1]


class FakeHandle:
    def __init__(self, text):
        self.text = text
        self.edits = []

    async def aedit(self, text):
        self.edits.append(text)
        self.text = text
        return {"ok": True}

    def edit(self, text):
        self.edits.append(text)
        return {"ok": True}


class FakeCtx:
    def __init__(self, home):
        self.home = home
        self.hooks = {}
        self.commands = {}
        self.posted = []

    def profile_name(self):
        return "default"

    def register_hook(self, name, cb):
        self.hooks[name] = cb

    def get_config(self, key, default=None):
        return default

    def register_command(self, name, handler, description="", args_hint=""):
        self.commands[name] = handler

    def post_message(self, text):
        h = FakeHandle(text)
        self.posted.append(h)
        return h

    async def apost_message(self, text):
        return self.post_message(text)

    def spawn_task(self, coro):
        coro.close()  # test only: worker loop itself is covered by queue tests
        return object()

    def dispatch_tool(self, tool, args):  # pragma: no cover
        raise AssertionError("worker must not run in this test")


def load_plugin():
    spec = importlib.util.spec_from_file_location(
        "auto_ingest_root", ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)])
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_hook_enqueues_pdf_only(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    pdf = tmp_path / "note.pdf"
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), "hello hook")
    doc.save(str(pdf)); doc.close()

    mod = load_plugin()
    ctx = FakeCtx(tmp_path)

    # Deterministic: no real worker thread in test; hook only enqueues.
    def fake_ensure(c):
        st = mod._get_state(c)
        if st.get("db") is None:
            st["db"] = mod.QueueDB(mod._db_path(c))
        return st

    mod._ensure_worker = fake_ensure
    mod.register(ctx)
    hook = ctx.hooks["post_llm_call"]
    msg = f"[The user sent a document: 'note.pdf'. It is saved at: {pdf}. Its text is not inlined here.]"
    hook(user_message=msg, session_id="s-9", platform="desktop")
    hook(user_message="no attachment here", session_id="s-9", platform="desktop")

    db = mod._get_state(ctx)["db"]
    assert db.stats() == {"pending": 1}
    job = db.claim_next()
    assert job.session_id == "s-9" and job.platform == "desktop"
    # interactive: editable status message posted, /ingest command works
    assert len(ctx.posted) == 1 and "В очереди" in ctx.posted[0].text
    assert "ingest" in ctx.commands
    assert "note.pdf" in ctx.commands["ingest"]("")
    db.close()
