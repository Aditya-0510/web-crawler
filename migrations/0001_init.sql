-- Durable metadata store for the distributed crawler.
-- PostgreSQL is the source of truth: Redis holds only fast, expendable state.

CREATE TABLE IF NOT EXISTS crawls (
    id               UUID PRIMARY KEY,
    status           TEXT        NOT NULL,
    seed_urls        TEXT[]      NOT NULL,
    allowed_domains  TEXT[]      NOT NULL DEFAULT '{}',
    max_depth        INTEGER     NOT NULL,
    max_pages        INTEGER     NOT NULL,
    pages_discovered INTEGER     NOT NULL DEFAULT 0,
    pages_crawled    INTEGER     NOT NULL DEFAULT 0,
    pages_failed     INTEGER     NOT NULL DEFAULT 0,
    pages_indexed    INTEGER     NOT NULL DEFAULT 0,
    error            TEXT        NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    completed_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT crawls_status_check CHECK (status IN ('queued','running','completed','failed','cancelled')),
    CONSTRAINT crawls_max_depth_check CHECK (max_depth >= 0),
    CONSTRAINT crawls_max_pages_check CHECK (max_pages > 0)
);

CREATE INDEX IF NOT EXISTS crawls_status_idx     ON crawls (status);
CREATE INDEX IF NOT EXISTS crawls_created_at_idx ON crawls (created_at DESC);

CREATE TABLE IF NOT EXISTS urls (
    id             BIGSERIAL PRIMARY KEY,
    crawl_id       UUID        NOT NULL REFERENCES crawls (id) ON DELETE CASCADE,
    url            TEXT        NOT NULL,
    normalized_url TEXT        NOT NULL,
    domain         TEXT        NOT NULL,
    parent_url     TEXT        NOT NULL DEFAULT '',
    status         TEXT        NOT NULL DEFAULT 'pending',
    depth          INTEGER     NOT NULL DEFAULT 0,
    http_status    INTEGER     NOT NULL DEFAULT 0,
    content_type   TEXT        NOT NULL DEFAULT '',
    retry_count    INTEGER     NOT NULL DEFAULT 0,
    last_error     TEXT        NOT NULL DEFAULT '',
    discovered_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    crawled_at     TIMESTAMPTZ,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT urls_status_check CHECK (status IN ('pending','crawling','crawled','failed','skipped','dead_letter')),
    -- A normalized URL is crawled at most once per crawl. This is the durable
    -- half of deduplication; Redis provides the fast distributed claim.
    CONSTRAINT urls_crawl_normalized_key UNIQUE (crawl_id, normalized_url)
);

CREATE INDEX IF NOT EXISTS urls_crawl_status_idx ON urls (crawl_id, status);
CREATE INDEX IF NOT EXISTS urls_domain_idx       ON urls (domain);
CREATE INDEX IF NOT EXISTS urls_stale_idx        ON urls (status, updated_at) WHERE status = 'crawling';

CREATE TABLE IF NOT EXISTS pages (
    id             BIGSERIAL PRIMARY KEY,
    url_id         BIGINT      NOT NULL REFERENCES urls (id) ON DELETE CASCADE,
    crawl_id       UUID        NOT NULL REFERENCES crawls (id) ON DELETE CASCADE,
    url            TEXT        NOT NULL,
    normalized_url TEXT        NOT NULL,
    domain         TEXT        NOT NULL,
    title          TEXT        NOT NULL DEFAULT '',
    description    TEXT        NOT NULL DEFAULT '',
    headings       TEXT[]      NOT NULL DEFAULT '{}',
    text_content   TEXT        NOT NULL DEFAULT '',
    word_count     INTEGER     NOT NULL DEFAULT 0,
    http_status    INTEGER     NOT NULL DEFAULT 0,
    content_type   TEXT        NOT NULL DEFAULT '',
    content_hash   TEXT        NOT NULL,
    crawled_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    indexed_at     TIMESTAMPTZ,
    -- One stored page per crawled URL; re-crawls update it in place, which
    -- makes repeated Kafka delivery harmless.
    CONSTRAINT pages_url_id_key UNIQUE (url_id)
);

CREATE INDEX IF NOT EXISTS pages_crawl_idx        ON pages (crawl_id);
CREATE INDEX IF NOT EXISTS pages_content_hash_idx ON pages (content_hash);
CREATE INDEX IF NOT EXISTS pages_domain_idx       ON pages (domain);

CREATE TABLE IF NOT EXISTS workers (
    id             TEXT PRIMARY KEY,
    status         TEXT        NOT NULL DEFAULT 'alive',
    hostname       TEXT        NOT NULL DEFAULT '',
    current_job    TEXT        NOT NULL DEFAULT '',
    processed_jobs BIGINT      NOT NULL DEFAULT 0,
    failed_jobs    BIGINT      NOT NULL DEFAULT 0,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT workers_status_check CHECK (status IN ('alive','stale','stopped'))
);

CREATE INDEX IF NOT EXISTS workers_heartbeat_idx ON workers (last_heartbeat DESC);
