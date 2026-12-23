-- Keep the terminal classification independent of redacted worker diagnostics.
-- Older builds have no classification and retain the text-based API fallback.
ALTER TABLE builds ADD COLUMN failure_info jsonb;
