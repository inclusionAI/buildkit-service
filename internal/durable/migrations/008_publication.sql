ALTER TABLE builds ADD COLUMN publishing boolean NOT NULL DEFAULT false,
    ADD COLUMN publication_unknown boolean NOT NULL DEFAULT false;
CREATE TABLE execution_outputs (
    build_id text NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    stage text NOT NULL CHECK(stage IN ('oci','nydus')),
    source text NOT NULL,
    target text NOT NULL,
    digest text NOT NULL CHECK(digest ~ '^sha256:[0-9a-f]{64}$'),
    phase text NOT NULL DEFAULT 'selected' CHECK(phase IN ('selected','sending','verified')),
    PRIMARY KEY(build_id, stage),
    UNIQUE(build_id, target)
);
CREATE TABLE publication_targets (
    target text PRIMARY KEY,
    build_id text NOT NULL REFERENCES builds(id)
);
CREATE INDEX builds_publication_due ON builds(entry_scope,next_run_at) WHERE publishing OR publication_unknown;
CREATE INDEX builds_push_ready ON builds(entry_scope,next_run_at,created_at,id)
    WHERE push AND state='queued' AND execution_owner IS NULL;
CREATE INDEX builds_push_expired_owner ON builds(entry_scope,lease_until,next_run_at)
    WHERE push AND execution_owner IS NOT NULL;
CREATE INDEX publication_targets_owner ON publication_targets(build_id);
