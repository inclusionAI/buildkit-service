ALTER TABLE builds
    ADD COLUMN sync_wait_token text,
    ADD COLUMN sync_wait_expires_at timestamptz,
    ADD CONSTRAINT builds_sync_wait_pair
        CHECK ((sync_wait_token IS NULL) = (sync_wait_expires_at IS NULL));
CREATE INDEX builds_expired_sync_waits ON builds (sync_wait_expires_at, id)
    WHERE sync_wait_expires_at IS NOT NULL;

CREATE FUNCTION durable_release_terminal_wait() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.sync_wait_token := NULL;
    NEW.sync_wait_expires_at := NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER build_release_terminal_wait BEFORE UPDATE OF state ON builds
    FOR EACH ROW WHEN (NEW.state IN ('canceled','failed','succeeded') AND NEW.sync_wait_token IS NOT NULL)
    EXECUTE FUNCTION durable_release_terminal_wait();
