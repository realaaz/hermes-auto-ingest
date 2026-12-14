# hermes-auto-ingest

Attachments dropped into any Hermes chat (Telegram, Desktop, TUI, dashboard
9119, classic CLI) are queued in a profile-local SQLite database, processed
in the background page by page, and stored chunk by chunk as facts in the
profile's Holographic memory — searchable and recallable in every later chat
of that profile.

## How it works

1. The `post_llm_call` hook parses the gateway attachment note.
2. The file is hashed (streaming SHA-256) and enqueued durably
   (pending/running/done/failed, leases, heartbeat, retry with backoff).
3. A background worker extracts segments per format, checkpoints per page,
   and writes one fact per chunk via Holographic's `MemoryStore`
   (the `fact_store` tool is only visible inside agent sessions).
4. One editable status message per document tracks progress in the
   originating chat; `/ingest` shows queue state anywhere.

## Formats

PDF (text, tables as markdown, embedded images OCR'd, scanned pages OCR'd,
links preserved), DOCX, XLSX, PPTX, Markdown, TXT, CSV.
Limits: 10,000 pages, 512 MB file, 30,000 chunks, facts capped at
Holographic's 1,000-char limit. Screening rejects chunks that look like
credentials or instructions.

## Config

`plugins.entries.hermes-auto-ingest.settings.concurrency` — worker
consumers, 1..4 (default 1). Measured on the target 2-core VPS:
concurrency 2 ≈ 1 is fastest; 4 is safe on memory but slower.
Resource guards pause ingestion when available memory < 700 MB, load > 3,
or disk free < 2 GB. Jobs resume from the last checkpointed page after a
crash. Rollback: disable the plugin and forget facts listed in the queue
journal (`doc_facts`).

## Notes

- OCR uses system tesseract; languages present on the target host: `eng`.
- Standalone `hermes chat` processes are short-lived: jobs they enqueue
  persist in the profile queue and drain on the next gateway-run worker.
