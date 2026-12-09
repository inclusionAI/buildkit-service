ALTER TABLE execution_outputs
    ADD COLUMN send_count smallint NOT NULL DEFAULT 0,
    ADD COLUMN send_after timestamptz;
-- Allow a complete send window for outputs armed by a previous executor version.
UPDATE execution_outputs SET send_count=1, send_after=clock_timestamp()+interval '45 seconds'
WHERE phase='sending';
