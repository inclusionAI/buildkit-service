-- Each recovery scan must use its corresponding partial index on a representative analyzed data set.
CREATE INDEX IF NOT EXISTS builds_reap_lease ON builds (lease_until)
    WHERE execution_owner IS NOT NULL AND NOT publishing;
CREATE INDEX IF NOT EXISTS builds_reap_deadline ON builds (deadline_at)
    WHERE execution_owner IS NULL AND state='queued' AND NOT publishing;
