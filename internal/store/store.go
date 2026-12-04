// Package store is the PostgreSQL persistence layer. PostgreSQL is the durable
// source of truth for crawls, URLs, pages and worker heartbeats.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/models"
)

// ErrNotFound is returned when a requested row does not exist.
var ErrNotFound = errors.New("store: not found")

// Store wraps a pgx connection pool.
type Store struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

// New opens a pooled connection to PostgreSQL.
func New(ctx context.Context, cfg config.Postgres) (*Store, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres url: %w", err)
	}
	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MaxConnLifetime = cfg.MaxConnLife
	poolCfg.MaxConnIdleTime = cfg.MaxConnIdle

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	return &Store{pool: pool, timeout: cfg.QueryTimeout}, nil
}

// Pool exposes the underlying pool (used by the migration runner).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close releases all connections.
func (s *Store) Close() { s.pool.Close() }

// Ping verifies connectivity for health checks.
func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	return s.pool.Ping(ctx)
}

func (s *Store) ctx(parent context.Context) (context.Context, context.CancelFunc) {
	if s.timeout <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, s.timeout)
}

// ---------------------------------------------------------------------------
// Crawls
// ---------------------------------------------------------------------------

const crawlColumns = `id, status, seed_urls, allowed_domains, max_depth, max_pages,
	pages_discovered, pages_crawled, pages_failed, pages_indexed, error,
	created_at, started_at, completed_at, updated_at`

// CreateCrawl inserts a new crawl in the QUEUED state.
func (s *Store) CreateCrawl(ctx context.Context, c *models.Crawl) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		INSERT INTO crawls (id, status, seed_urls, allowed_domains, max_depth, max_pages)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		c.ID, string(c.Status), c.SeedURLs, c.AllowedDomains, c.MaxDepth, c.MaxPages)
	if err != nil {
		return fmt.Errorf("insert crawl: %w", err)
	}
	return nil
}

// GetCrawl loads a crawl by id.
func (s *Store) GetCrawl(ctx context.Context, id uuid.UUID) (*models.Crawl, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	row := s.pool.QueryRow(ctx, `SELECT `+crawlColumns+` FROM crawls WHERE id = $1`, id)
	c, err := scanCrawl(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get crawl: %w", err)
	}
	return c, nil
}

// ListCrawls returns crawls newest first.
func (s *Store) ListCrawls(ctx context.Context, limit, offset int) ([]*models.Crawl, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `SELECT `+crawlColumns+`
		FROM crawls ORDER BY created_at DESC LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list crawls: %w", err)
	}
	defer rows.Close()

	var out []*models.Crawl
	for rows.Next() {
		c, err := scanCrawl(rows)
		if err != nil {
			return nil, fmt.Errorf("scan crawl: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ListCrawlsByStatus returns crawls currently in one of the given states.
func (s *Store) ListCrawlsByStatus(ctx context.Context, statuses ...models.CrawlStatus) ([]*models.Crawl, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	names := make([]string, 0, len(statuses))
	for _, st := range statuses {
		names = append(names, string(st))
	}
	rows, err := s.pool.Query(ctx, `SELECT `+crawlColumns+` FROM crawls WHERE status = ANY($1)`, names)
	if err != nil {
		return nil, fmt.Errorf("list crawls by status: %w", err)
	}
	defer rows.Close()

	var out []*models.Crawl
	for rows.Next() {
		c, err := scanCrawl(rows)
		if err != nil {
			return nil, fmt.Errorf("scan crawl: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanCrawl(row rowScanner) (*models.Crawl, error) {
	var c models.Crawl
	var status string
	if err := row.Scan(&c.ID, &status, &c.SeedURLs, &c.AllowedDomains, &c.MaxDepth, &c.MaxPages,
		&c.PagesDiscovered, &c.PagesCrawled, &c.PagesFailed, &c.PagesIndexed, &c.Error,
		&c.CreatedAt, &c.StartedAt, &c.CompletedAt, &c.UpdatedAt); err != nil {
		return nil, err
	}
	c.Status = models.CrawlStatus(status)
	return &c, nil
}

// TransitionCrawl moves a crawl to next only if its current status is one of
// from. It returns false when the transition was not applicable, which makes
// duplicate Kafka deliveries harmless.
func (s *Store) TransitionCrawl(ctx context.Context, id uuid.UUID, from []models.CrawlStatus, next models.CrawlStatus, errMsg string) (bool, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	names := make([]string, 0, len(from))
	for _, st := range from {
		names = append(names, string(st))
	}

	tag, err := s.pool.Exec(ctx, `
		UPDATE crawls SET
			status       = $2,
			error        = CASE WHEN $3 <> '' THEN $3 ELSE error END,
			started_at   = CASE WHEN $2 = 'running' AND started_at IS NULL THEN now() ELSE started_at END,
			completed_at = CASE WHEN $2 IN ('completed','failed','cancelled') THEN now() ELSE completed_at END,
			updated_at   = now()
		WHERE id = $1 AND status = ANY($4)`,
		id, string(next), errMsg, names)
	if err != nil {
		return false, fmt.Errorf("transition crawl: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// CrawlCounters is a set of relative counter updates for a crawl.
type CrawlCounters struct {
	Discovered int
	Crawled    int
	Failed     int
	Indexed    int
}

// IncrementCrawlCounters applies relative updates to a crawl's statistics.
func (s *Store) IncrementCrawlCounters(ctx context.Context, id uuid.UUID, d CrawlCounters) error {
	if d == (CrawlCounters{}) {
		return nil
	}
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		UPDATE crawls SET
			pages_discovered = pages_discovered + $2,
			pages_crawled    = pages_crawled + $3,
			pages_failed     = pages_failed + $4,
			pages_indexed    = pages_indexed + $5,
			updated_at       = now()
		WHERE id = $1`, id, d.Discovered, d.Crawled, d.Failed, d.Indexed)
	if err != nil {
		return fmt.Errorf("increment crawl counters: %w", err)
	}
	return nil
}

// RecomputeCrawlCounters derives a crawl's statistics from the urls and pages
// tables. Deriving instead of accumulating keeps the numbers correct even when
// Kafka redelivers result messages.
func (s *Store) RecomputeCrawlCounters(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		UPDATE crawls c SET
			pages_discovered = (SELECT count(*) FROM urls u WHERE u.crawl_id = c.id),
			pages_crawled    = (SELECT count(*) FROM urls u WHERE u.crawl_id = c.id AND u.status = 'crawled'),
			pages_failed     = (SELECT count(*) FROM urls u WHERE u.crawl_id = c.id AND u.status IN ('failed','dead_letter')),
			pages_indexed    = (SELECT count(*) FROM pages p WHERE p.crawl_id = c.id AND p.indexed_at IS NOT NULL),
			updated_at       = now()
		WHERE c.id = $1`, id)
	if err != nil {
		return fmt.Errorf("recompute crawl counters: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// URLs
// ---------------------------------------------------------------------------

const urlColumns = `id, crawl_id, url, normalized_url, domain, parent_url, status, depth,
	http_status, content_type, retry_count, last_error, discovered_at, crawled_at`

// UpsertURL records a discovered URL. inserted reports whether this call was
// the one that created the row, which lets callers count real discoveries even
// when a Kafka message is delivered twice.
func (s *Store) UpsertURL(ctx context.Context, u *models.URL) (id int64, inserted bool, err error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	err = s.pool.QueryRow(ctx, `
		INSERT INTO urls (crawl_id, url, normalized_url, domain, parent_url, status, depth)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (crawl_id, normalized_url) DO UPDATE
			SET updated_at = urls.updated_at
		RETURNING id, (xmax = 0)`,
		u.CrawlID, u.URL, u.NormalizedURL, u.Domain, u.ParentURL, string(u.Status), u.Depth).
		Scan(&id, &inserted)
	if err != nil {
		return 0, false, fmt.Errorf("upsert url: %w", err)
	}
	return id, inserted, nil
}

// ClaimURLForCrawl moves a URL from 'pending' to 'crawling' and records the
// owning worker. It reports false when the URL is not claimable: it was
// already crawled, reached another terminal state, or is being crawled by a
// different worker. That makes duplicate Kafka deliveries (redelivery after a
// crash, or a job republished by the reconciler) safe to drop.
//
// A worker may re-claim a URL it already holds, so a handler retry of the same
// message is not mistaken for a duplicate.
func (s *Store) ClaimURLForCrawl(ctx context.Context, id int64, workerID string) (bool, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	tag, err := s.pool.Exec(ctx, `
		UPDATE urls SET status='crawling', worker_id=$2, updated_at=now()
		WHERE id=$1
		  AND (status='pending' OR (status='crawling' AND worker_id=$2))`, id, workerID)
	if err != nil {
		return false, fmt.Errorf("claim url for crawl: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkURLSkippedByKey records that a URL will not be crawled, addressed by its
// natural key because the caller may not have the row id. Only non-terminal
// rows are touched, so it never overwrites a real outcome.
func (s *Store) MarkURLSkippedByKey(ctx context.Context, crawlID uuid.UUID, normalizedURL, reason string) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	if len(reason) > 1000 {
		reason = reason[:1000]
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE urls SET status='skipped', last_error=$3, updated_at=now()
		WHERE crawl_id=$1 AND normalized_url=$2 AND status IN ('pending','crawling')`,
		crawlID, normalizedURL, reason)
	if err != nil {
		return fmt.Errorf("mark url skipped: %w", err)
	}
	return nil
}

// MarkURLCrawled records a successful fetch.
func (s *Store) MarkURLCrawled(ctx context.Context, id int64, httpStatus int, contentType string) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	_, err := s.pool.Exec(ctx, `
		UPDATE urls SET status='crawled', http_status=$2, content_type=$3,
			last_error='', crawled_at=now(), updated_at=now()
		WHERE id=$1`, id, httpStatus, contentType)
	if err != nil {
		return fmt.Errorf("mark url crawled: %w", err)
	}
	return nil
}

// MarkURLOutcome records a non-success terminal or retryable state.
func (s *Store) MarkURLOutcome(ctx context.Context, id int64, status models.URLStatus, httpStatus int, retryCount int, lastErr string) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	if len(lastErr) > 1000 {
		lastErr = lastErr[:1000]
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE urls SET status=$2, http_status=$3, retry_count=$4, last_error=$5, updated_at=now()
		WHERE id=$1`, id, string(status), httpStatus, retryCount, lastErr)
	if err != nil {
		return fmt.Errorf("mark url outcome: %w", err)
	}
	return nil
}

// ListPagesByCrawl returns the crawled pages of a crawl.
func (s *Store) ListPagesByCrawl(ctx context.Context, crawlID uuid.UUID, limit, offset int) ([]*models.Page, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT id, url_id, crawl_id, url, domain, title, description, headings,
		       word_count, http_status, content_type, content_hash, crawled_at, indexed_at
		FROM pages WHERE crawl_id = $1 ORDER BY crawled_at DESC LIMIT $2 OFFSET $3`,
		crawlID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list pages: %w", err)
	}
	defer rows.Close()

	var out []*models.Page
	for rows.Next() {
		var p models.Page
		if err := rows.Scan(&p.ID, &p.URLID, &p.CrawlID, &p.URL, &p.Domain, &p.Title, &p.Description,
			&p.Headings, &p.WordCount, &p.HTTPStatus, &p.ContentType, &p.ContentHash,
			&p.CrawledAt, &p.IndexedAt); err != nil {
			return nil, fmt.Errorf("scan page: %w", err)
		}
		out = append(out, &p)
	}
	return out, rows.Err()
}

// CountURLsByStatus returns the number of URLs per status for a crawl.
func (s *Store) CountURLsByStatus(ctx context.Context, crawlID uuid.UUID) (map[models.URLStatus]int, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM urls WHERE crawl_id=$1 GROUP BY status`, crawlID)
	if err != nil {
		return nil, fmt.Errorf("count urls: %w", err)
	}
	defer rows.Close()

	out := make(map[models.URLStatus]int)
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, fmt.Errorf("scan url count: %w", err)
		}
		out[models.URLStatus(status)] = n
	}
	return out, rows.Err()
}

// HasActiveURLs reports whether any URL of the crawl is still 'pending' or
// 'crawling'. It is an index probe on (crawl_id, status), so it stays cheap no
// matter how large the crawl is, unlike a full count.
func (s *Store) HasActiveURLs(ctx context.Context, crawlID uuid.UUID) (bool, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	var active bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM urls WHERE crawl_id=$1 AND status IN ('pending','crawling')
		)`, crawlID).Scan(&active)
	if err != nil {
		return false, fmt.Errorf("check active urls: %w", err)
	}
	return active, nil
}

// StaleURL is a job whose owning worker disappeared mid-flight.
type StaleURL struct {
	models.URL
	MaxDepth       int
	MaxPages       int
	AllowedDomains []string
}

// ReclaimStaleURLs finds URLs stuck in 'crawling' beyond olderThan, resets them
// to 'pending' and returns them so the scheduler can republish them. This is
// how the system recovers work lost to a crashed worker.
func (s *Store) ReclaimStaleURLs(ctx context.Context, olderThan time.Duration, limit int) ([]StaleURL, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		WITH stale AS (
			SELECT u.id
			FROM urls u
			JOIN crawls c ON c.id = u.crawl_id
			WHERE u.status = 'crawling'
			  AND u.updated_at < now() - make_interval(secs => $1)
			  AND c.status = 'running'
			ORDER BY u.updated_at
			LIMIT $2
			FOR UPDATE OF u SKIP LOCKED
		), reclaimed AS (
			UPDATE urls u
			SET status = 'pending', retry_count = u.retry_count + 1, updated_at = now()
			WHERE u.id IN (SELECT id FROM stale)
			RETURNING u.id, u.crawl_id, u.url, u.normalized_url, u.domain, u.parent_url,
			          u.status, u.depth, u.retry_count
		)
		SELECT r.id, r.crawl_id, r.url, r.normalized_url, r.domain, r.parent_url,
		       r.status, r.depth, r.retry_count, c.max_depth, c.max_pages, c.allowed_domains
		FROM reclaimed r
		JOIN crawls c ON c.id = r.crawl_id`,
		olderThan.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("reclaim stale urls: %w", err)
	}
	return scanStaleURLs(rows)
}

// ReclaimStalledURLs recovers 'pending' URLs whose Kafka message was lost, for
// example because a consumer gave up on it during an infrastructure outage, or
// because publishing failed after the row was written.
//
// A pending row alone is not proof of loss: its message may simply be queued
// behind a backlog. The signal used is that the whole crawl has stopped moving,
// so no URL of a running crawl has changed state for idleFor. In that state
// every remaining pending row is orphaned, so each one is touched (which also
// keeps it from being picked again until the crawl stalls once more) and
// returned for republishing. A republished duplicate is harmless because
// workers only crawl URLs they can claim with ClaimURLForCrawl.
func (s *Store) ReclaimStalledURLs(ctx context.Context, idleFor time.Duration, limit int) ([]StaleURL, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		WITH stalled AS (
			SELECT c.id
			FROM crawls c
			WHERE c.status = 'running'
			  AND NOT EXISTS (
				SELECT 1 FROM urls u
				WHERE u.crawl_id = c.id
				  AND u.updated_at >= now() - make_interval(secs => $1)
			  )
		), orphaned AS (
			SELECT u.id
			FROM urls u
			WHERE u.crawl_id IN (SELECT id FROM stalled)
			  AND u.status = 'pending'
			ORDER BY u.id
			LIMIT $2
			FOR UPDATE OF u SKIP LOCKED
		), touched AS (
			UPDATE urls u
			SET updated_at = now()
			WHERE u.id IN (SELECT id FROM orphaned)
			RETURNING u.id, u.crawl_id, u.url, u.normalized_url, u.domain, u.parent_url,
			          u.status, u.depth, u.retry_count
		)
		SELECT t.id, t.crawl_id, t.url, t.normalized_url, t.domain, t.parent_url,
		       t.status, t.depth, t.retry_count, c.max_depth, c.max_pages, c.allowed_domains
		FROM touched t
		JOIN crawls c ON c.id = t.crawl_id`,
		idleFor.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("reclaim stalled urls: %w", err)
	}
	return scanStaleURLs(rows)
}

func scanStaleURLs(rows pgx.Rows) ([]StaleURL, error) {
	defer rows.Close()

	var out []StaleURL
	for rows.Next() {
		var s StaleURL
		var status string
		if err := rows.Scan(&s.ID, &s.CrawlID, &s.URL.URL, &s.NormalizedURL, &s.Domain, &s.ParentURL,
			&status, &s.Depth, &s.RetryCount, &s.MaxDepth, &s.MaxPages, &s.AllowedDomains); err != nil {
			return nil, fmt.Errorf("scan stale url: %w", err)
		}
		s.Status = models.URLStatus(status)
		out = append(out, s)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

// UpsertPage stores extracted content. changed reports whether the content hash
// differs from what was stored before, which lets the indexer skip unchanged
// documents.
func (s *Store) UpsertPage(ctx context.Context, p *models.Page) (id int64, changed bool, err error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	var previousHash string
	err = s.pool.QueryRow(ctx, `
		WITH previous AS (
			SELECT content_hash FROM pages WHERE url_id = $1
		), upserted AS (
			INSERT INTO pages (url_id, crawl_id, url, normalized_url, domain, title, description,
			                   headings, text_content, word_count, http_status, content_type,
			                   content_hash, crawled_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13, now())
			ON CONFLICT (url_id) DO UPDATE SET
				title        = EXCLUDED.title,
				description  = EXCLUDED.description,
				headings     = EXCLUDED.headings,
				text_content = EXCLUDED.text_content,
				word_count   = EXCLUDED.word_count,
				http_status  = EXCLUDED.http_status,
				content_type = EXCLUDED.content_type,
				content_hash = EXCLUDED.content_hash,
				crawled_at   = now()
			RETURNING id
		)
		SELECT upserted.id, COALESCE((SELECT content_hash FROM previous), '')
		FROM upserted`,
		p.URLID, p.CrawlID, p.URL, p.NormalizedURL, p.Domain, p.Title, p.Description, p.Headings,
		p.TextContent, p.WordCount, p.HTTPStatus, p.ContentType, p.ContentHash).
		Scan(&id, &previousHash)
	if err != nil {
		return 0, false, fmt.Errorf("upsert page: %w", err)
	}
	return id, previousHash != p.ContentHash, nil
}

// MarkPageIndexed flags a page as present in OpenSearch. newlyIndexed is false
// if the page was already marked, so counters stay correct under retries.
func (s *Store) MarkPageIndexed(ctx context.Context, pageID int64, contentHash string) (newlyIndexed bool, err error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	tag, err := s.pool.Exec(ctx, `
		UPDATE pages SET indexed_at = now()
		WHERE id = $1 AND content_hash = $2 AND indexed_at IS NULL`, pageID, contentHash)
	if err != nil {
		return false, fmt.Errorf("mark page indexed: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ---------------------------------------------------------------------------
// Workers
// ---------------------------------------------------------------------------

// Heartbeat upserts the liveness record of a worker.
func (s *Store) Heartbeat(ctx context.Context, w *models.Worker) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, status, hostname, current_job, processed_jobs, failed_jobs, started_at, last_heartbeat)
		VALUES ($1,$2,$3,$4,$5,$6,$7, now())
		ON CONFLICT (id) DO UPDATE SET
			status         = EXCLUDED.status,
			hostname       = EXCLUDED.hostname,
			current_job    = EXCLUDED.current_job,
			processed_jobs = EXCLUDED.processed_jobs,
			failed_jobs    = EXCLUDED.failed_jobs,
			last_heartbeat = now()`,
		w.ID, string(w.Status), w.Hostname, w.CurrentJob, w.ProcessedJobs, w.FailedJobs, w.StartedAt)
	if err != nil {
		return fmt.Errorf("worker heartbeat: %w", err)
	}
	return nil
}

// ListWorkers returns all known workers, freshest first.
func (s *Store) ListWorkers(ctx context.Context) ([]*models.Worker, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT id, status, hostname, current_job, processed_jobs, failed_jobs, started_at, last_heartbeat
		FROM workers ORDER BY last_heartbeat DESC`)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()

	var out []*models.Worker
	for rows.Next() {
		var w models.Worker
		var status string
		if err := rows.Scan(&w.ID, &status, &w.Hostname, &w.CurrentJob, &w.ProcessedJobs,
			&w.FailedJobs, &w.StartedAt, &w.LastHeartbeat); err != nil {
			return nil, fmt.Errorf("scan worker: %w", err)
		}
		w.Status = models.WorkerStatus(status)
		out = append(out, &w)
	}
	return out, rows.Err()
}

// MarkStaleWorkers flags workers whose heartbeat is older than threshold.
func (s *Store) MarkStaleWorkers(ctx context.Context, threshold time.Duration) (int64, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	tag, err := s.pool.Exec(ctx, `
		UPDATE workers SET status='stale'
		WHERE status='alive' AND last_heartbeat < now() - make_interval(secs => $1)`,
		threshold.Seconds())
	if err != nil {
		return 0, fmt.Errorf("mark stale workers: %w", err)
	}
	return tag.RowsAffected(), nil
}

// CountAliveWorkers returns the number of workers with a fresh heartbeat.
func (s *Store) CountAliveWorkers(ctx context.Context, threshold time.Duration) (int, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	var n int
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM workers
		WHERE status='alive' AND last_heartbeat > now() - make_interval(secs => $1)`,
		threshold.Seconds()).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count alive workers: %w", err)
	}
	return n, nil
}
