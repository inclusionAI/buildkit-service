ALTER TABLE builds ADD COLUMN keep_for interval NOT NULL DEFAULT interval '2 hours';
ALTER TABLE builds ADD COLUMN expires_at timestamptz;

CREATE FUNCTION durable_set_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('canceled','failed','succeeded') AND NEW.finished_at IS NOT NULL THEN
        NEW.expires_at := NEW.finished_at + NEW.keep_for;
    ELSE
        NEW.expires_at := NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER build_terminal_expiry BEFORE INSERT OR UPDATE OF state, finished_at, keep_for ON builds
    FOR EACH ROW EXECUTE FUNCTION durable_set_expiry();
UPDATE builds SET expires_at = finished_at + keep_for WHERE state IN ('canceled','failed','succeeded');

CREATE INDEX builds_unclaimed_deadline ON builds (deadline_at) WHERE state='queued' AND started_at IS NULL;
CREATE INDEX builds_terminal_expiry ON builds (expires_at) WHERE expires_at IS NOT NULL;
CREATE INDEX builds_queued_bytes ON builds (file_bytes) WHERE state = 'queued';
CREATE INDEX uploads_staging_bytes ON uploads (reserved_bytes) WHERE state = 'staging';

CREATE TABLE durable_file_gc (
    build_id text NOT NULL,
    file_store_id text NOT NULL,
    object_key text NOT NULL,
    file_bytes bigint NOT NULL,
    sha256 text NOT NULL,
    next_try_at timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (build_id, file_store_id, object_key)
);
CREATE INDEX durable_file_gc_ready ON durable_file_gc (next_try_at);
