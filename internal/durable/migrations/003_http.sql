ALTER TABLE builds ADD COLUMN options jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE build_log_chunks (
    build_id text NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    attempt_no integer NOT NULL,
    seq bigint NOT NULL,
    file_store_id text NOT NULL,
    object_key text NOT NULL,
    file_bytes bigint NOT NULL CHECK (file_bytes > 0),
    sha256 text NOT NULL,
    PRIMARY KEY (build_id, attempt_no, seq)
);
