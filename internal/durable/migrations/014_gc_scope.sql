ALTER TABLE uploads ADD COLUMN file_scope text;
ALTER TABLE durable_file_gc ADD COLUMN file_scope text;
UPDATE uploads u SET file_scope=b.entry_scope FROM builds b WHERE b.id=COALESCE(u.log_build_id,u.build_id);
UPDATE durable_file_gc g SET file_scope=b.entry_scope FROM builds b WHERE b.id=g.build_id;
CREATE INDEX durable_file_gc_scope_ready ON durable_file_gc(file_scope,next_try_at);
-- Enqueue only the immutable input. State and log retention use the existing TTL.
CREATE OR REPLACE FUNCTION durable_queue_success_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO durable_file_gc (file_scope, build_id, file_store_id, object_key, file_bytes, sha256)
    VALUES (NEW.entry_scope, NEW.id, NEW.file_store_id, NEW.object_key, NEW.file_bytes, NEW.sha256)
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$;
