-- Record which worker owns a URL so the jobs view can attribute work and
-- operators can correlate a stuck job with a specific worker instance.

ALTER TABLE urls ADD COLUMN IF NOT EXISTS worker_id TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS urls_worker_idx ON urls (worker_id) WHERE worker_id <> '';
CREATE INDEX IF NOT EXISTS urls_updated_at_idx ON urls (updated_at DESC);
