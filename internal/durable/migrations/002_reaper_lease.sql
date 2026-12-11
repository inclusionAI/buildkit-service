ALTER TABLE uploads ADD COLUMN reap_after timestamptz NOT NULL DEFAULT '-infinity';
CREATE INDEX uploads_reaper_retry ON uploads (reap_after) WHERE state = 'reaping';
