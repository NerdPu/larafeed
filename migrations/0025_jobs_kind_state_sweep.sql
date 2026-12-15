-- The recovery sweeps that run every Cron tick filter jobs by kind and state
-- (plus updated_at / last_error_class for staleness), which none of the
-- existing partial indexes cover, so each sweep scanned the whole jobs table.
-- Measured 2026-12-15: four sweep UPDATEs read ~1.02M rows in 24 hours
-- (over 40% of all D1 rows read) while writing almost nothing, and the cost
-- grows with retained terminal-job history. This index lets each sweep touch
-- only the few rows of its own kind and state.
CREATE INDEX jobs_kind_state_updated_error
    ON jobs(kind, state, updated_at, last_error_class, id);
