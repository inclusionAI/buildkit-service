-- Enqueue only the immutable input. State and log retention use the existing TTL.
CREATE FUNCTION durable_queue_success_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO durable_file_gc (build_id, file_store_id, object_key, file_bytes, sha256)
    VALUES (NEW.id, NEW.file_store_id, NEW.object_key, NEW.file_bytes, NEW.sha256)
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$;
CREATE TRIGGER build_success_input_gc AFTER UPDATE OF state ON builds
    FOR EACH ROW WHEN (NEW.state = 'succeeded' AND OLD.state IS DISTINCT FROM NEW.state)
    EXECUTE FUNCTION durable_queue_success_input();
