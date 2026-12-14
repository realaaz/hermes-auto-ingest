# hermes-auto-ingest

Durable attachment ingest for Hermes profiles. A PDF dropped into any chat is
queued in a profile-local SQLite database, processed page-batched in the
background, and written chunk-by-chunk into Holographic `fact_store` with a
source header (doc id, file, page). Progress is shown as one editable status
message in the originating chat; `/ingest` shows queue status anywhere.

Stage 1: PDF text only. See repo history for the queue/memory design.
