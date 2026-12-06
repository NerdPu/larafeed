-- Watermark for the orphan cleanup sweep over `entry_search`.
--
-- The cleanup used to delete orphans with one statement that LEFT JOINed the
-- whole FTS table, so every hourly run re-scanned the entire index
-- (~70k rows read, 2026-12-06) to remove at most 100 rows. It now examines
-- a bounded window of FTS rowids per run and records the last rowid examined
-- here; successive runs advance through the table and wrap to the start, so
-- a run costs O(window) rows read while orphans are still eventually
-- removed. See src/worker/search/indexer.ts (removeOrphanIndexRows).
CREATE TABLE search_indexer_state (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL CHECK (value >= 0)
) STRICT;
