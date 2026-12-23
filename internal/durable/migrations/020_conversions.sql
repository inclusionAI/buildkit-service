-- The reservation is visible to all entries before the shard upload starts.
-- A finished job may be superseded. Normal retention cleans up unused keys.
CREATE TABLE conversion_requests (
    entry_scope text NOT NULL,
    image text NOT NULL,
    upload_id text NOT NULL UNIQUE REFERENCES uploads(build_id) ON DELETE CASCADE,
    PRIMARY KEY (entry_scope, image)
);
