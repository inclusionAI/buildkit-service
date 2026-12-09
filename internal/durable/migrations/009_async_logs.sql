-- NULL identifies attempts written by an older executor during a rolling upgrade.
ALTER TABLE execution_attempts ADD COLUMN log_state text
    CHECK (log_state IN ('open','draining','complete','partial'));
