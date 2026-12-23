ALTER TABLE executor_workers ADD COLUMN address_revision bigint NOT NULL DEFAULT 0 CHECK (address_revision >= 0);
-- Older binaries do not write address_revision. Once an inventory has opted
-- into versioning they must not restore an obsolete address during rollout.
CREATE FUNCTION guard_worker_address_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.address_revision > 0 AND NEW.addr <> OLD.addr AND NEW.addr <> 'reaped:' || OLD.uid
       AND NEW.address_revision <= OLD.address_revision THEN
        RAISE EXCEPTION 'worker address revision must increase';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER executor_worker_address_revision BEFORE UPDATE OF addr ON executor_workers
    FOR EACH ROW EXECUTE FUNCTION guard_worker_address_revision();
