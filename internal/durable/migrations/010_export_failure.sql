ALTER TABLE execution_solves
    ADD COLUMN export_error text,
    ADD COLUMN export_error_at timestamptz,
    ADD COLUMN manifest_missing_since timestamptz,
    ADD CHECK ((export_error IS NULL) = (export_error_at IS NULL)),
    ADD CHECK (manifest_missing_since IS NULL OR export_error IS NOT NULL);
