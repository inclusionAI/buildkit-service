-- Initial schema for T02: the uploads and builds tables required by the intake window.
-- uploads only moves between staging/committed/reaping; committed rows are cleaned by the builds
-- retention cleanup while the reaper handles uncommitted reservations, including orphans whose
-- files were written before the transaction failed to commit.

CREATE TABLE IF NOT EXISTS uploads (
    build_id       text PRIMARY KEY,
    state          text NOT NULL,
    file_store_id  text NOT NULL,
    object_key     text NOT NULL,
    reserved_bytes bigint NOT NULL,
    actual_bytes   bigint NOT NULL DEFAULT 0,
    sha256         text NOT NULL DEFAULT '',
    image          text NOT NULL DEFAULT '',
    mode           text NOT NULL DEFAULT '',
    image_type     text NOT NULL DEFAULT '',
    push           boolean NOT NULL DEFAULT true,
    reserved_at    timestamptz NOT NULL,
    expires_at     timestamptz NOT NULL,
    committed_at   timestamptz,
    CONSTRAINT uploads_state_check CHECK (state IN ('staging', 'committed', 'reaping'))
);

-- Object keys are unique inside each shard file service instance; a key admits identical content only.
CREATE UNIQUE INDEX IF NOT EXISTS uploads_store_key_uq ON uploads (file_store_id, object_key);
CREATE INDEX IF NOT EXISTS uploads_reap_scan ON uploads (state, expires_at);

CREATE TABLE IF NOT EXISTS builds (
    id                 text PRIMARY KEY,
    upload_id          text NOT NULL UNIQUE REFERENCES uploads (build_id) ON DELETE CASCADE,
    state              text NOT NULL,
    entry_scope        text NOT NULL,
    file_store_id      text NOT NULL,
    object_key         text NOT NULL,
    file_bytes         bigint NOT NULL,
    sha256             text NOT NULL,
    image              text NOT NULL,
    routed_target      text NOT NULL,
    mode               text NOT NULL,
    image_type         text NOT NULL,
    push               boolean NOT NULL,
    deadline_at        timestamptz NOT NULL,
    created_at         timestamptz NOT NULL,
    started_at         timestamptz,
    finished_at        timestamptz,
    cancel_requested_at timestamptz,
    error              text,
    CONSTRAINT builds_state_check CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'canceled'))
);

CREATE INDEX IF NOT EXISTS builds_entry_list ON builds (entry_scope, created_at, id);
CREATE INDEX IF NOT EXISTS builds_state ON builds (state);
