-- A late private manifest may still supersede the exporter error. Keep
-- sanitized evidence on this solve until recovery confirms terminal failure.
ALTER TABLE execution_solves ADD COLUMN export_failure_info jsonb;
