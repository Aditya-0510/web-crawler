package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/saditya/distributed-crawler/internal/models"
)

// Stats is the system-wide snapshot rendered on the dashboard. Everything here
// is derived from the durable tables, never accumulated from Kafka messages.
type Stats struct {
	TotalCrawls     int `json:"total_crawls"`
	QueuedCrawls    int `json:"queued_crawls"`
	RunningCrawls   int `json:"running_crawls"`
	CompletedCrawls int `json:"completed_crawls"`
	FailedCrawls    int `json:"failed_crawls"`
	CancelledCrawls int `json:"cancelled_crawls"`

	PagesDiscovered int `json:"pages_discovered"`
	PagesPending    int `json:"pages_pending"`
	PagesCrawling   int `json:"pages_crawling"`
	PagesCrawled    int `json:"pages_crawled"`
	PagesFailed     int `json:"pages_failed"`
	PagesSkipped    int `json:"pages_skipped"`
	PagesDeadLetter int `json:"pages_dead_letter"`
	PagesIndexed    int `json:"pages_indexed"`

	WorkersTotal int `json:"workers_total"`
	WorkersAlive int `json:"workers_alive"`
	WorkersStale int `json:"workers_stale"`

	DomainsCrawled int `json:"domains_crawled"`
}

// GlobalStats aggregates crawl, URL, page and worker counts in three queries.
func (s *Store) GlobalStats(ctx context.Context, workerFreshness time.Duration) (*Stats, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	var out Stats

	err := s.pool.QueryRow(ctx, `
		SELECT
			count(*),
			count(*) FILTER (WHERE status = 'queued'),
			count(*) FILTER (WHERE status = 'running'),
			count(*) FILTER (WHERE status = 'completed'),
			count(*) FILTER (WHERE status = 'failed'),
			count(*) FILTER (WHERE status = 'cancelled')
		FROM crawls`).
		Scan(&out.TotalCrawls, &out.QueuedCrawls, &out.RunningCrawls,
			&out.CompletedCrawls, &out.FailedCrawls, &out.CancelledCrawls)
	if err != nil {
		return nil, fmt.Errorf("crawl stats: %w", err)
	}

	err = s.pool.QueryRow(ctx, `
		SELECT
			count(*),
			count(*) FILTER (WHERE status = 'pending'),
			count(*) FILTER (WHERE status = 'crawling'),
			count(*) FILTER (WHERE status = 'crawled'),
			count(*) FILTER (WHERE status = 'failed'),
			count(*) FILTER (WHERE status = 'skipped'),
			count(*) FILTER (WHERE status = 'dead_letter'),
			count(DISTINCT domain)
		FROM urls`).
		Scan(&out.PagesDiscovered, &out.PagesPending, &out.PagesCrawling, &out.PagesCrawled,
			&out.PagesFailed, &out.PagesSkipped, &out.PagesDeadLetter, &out.DomainsCrawled)
	if err != nil {
		return nil, fmt.Errorf("url stats: %w", err)
	}

	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM pages WHERE indexed_at IS NOT NULL`).
		Scan(&out.PagesIndexed)
	if err != nil {
		return nil, fmt.Errorf("page stats: %w", err)
	}

	err = s.pool.QueryRow(ctx, `
		SELECT
			count(*),
			count(*) FILTER (WHERE status = 'alive' AND last_heartbeat > now() - make_interval(secs => $1)),
			count(*) FILTER (WHERE status <> 'alive' OR last_heartbeat <= now() - make_interval(secs => $1))
		FROM workers`, workerFreshness.Seconds()).
		Scan(&out.WorkersTotal, &out.WorkersAlive, &out.WorkersStale)
	if err != nil {
		return nil, fmt.Errorf("worker stats: %w", err)
	}

	return &out, nil
}

// JobState is the job-monitoring view of a URL. It is a presentation of the
// urls table: "retrying" is a pending URL that has already failed at least
// once, which is a distinction the crawl pipeline does not need but an operator
// does.
type JobState string

const (
	JobPending    JobState = "pending"
	JobRetrying   JobState = "retrying"
	JobProcessing JobState = "processing"
	JobCompleted  JobState = "completed"
	JobFailed     JobState = "failed"
	JobDeadLetter JobState = "dead_letter"
	JobSkipped    JobState = "skipped"
)

// jobStateExpr maps the urls table onto the job states above.
const jobStateExpr = `
	CASE
		WHEN u.status = 'pending'     AND u.retry_count > 0 THEN 'retrying'
		WHEN u.status = 'pending'                          THEN 'pending'
		WHEN u.status = 'crawling'                         THEN 'processing'
		WHEN u.status = 'crawled'                          THEN 'completed'
		WHEN u.status = 'failed'                           THEN 'failed'
		WHEN u.status = 'dead_letter'                      THEN 'dead_letter'
		ELSE 'skipped'
	END`

// Job is one row of the jobs page.
type Job struct {
	ID           int64      `json:"id"`
	CrawlID      uuid.UUID  `json:"crawl_id"`
	URL          string     `json:"url"`
	Domain       string     `json:"domain"`
	ParentURL    string     `json:"parent_url,omitempty"`
	State        JobState   `json:"state"`
	URLStatus    string     `json:"url_status"`
	Depth        int        `json:"depth"`
	Attempts     int        `json:"attempts"`
	HTTPStatus   int        `json:"http_status"`
	ContentType  string     `json:"content_type,omitempty"`
	WorkerID     string     `json:"worker_id,omitempty"`
	Error        string     `json:"error,omitempty"`
	DiscoveredAt time.Time  `json:"discovered_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	CrawledAt    *time.Time `json:"crawled_at,omitempty"`
}

// JobFilter narrows the jobs listing.
type JobFilter struct {
	CrawlID *uuid.UUID
	States  []JobState
	Domain  string
	Search  string
	Limit   int
	Offset  int
}

// ListJobs returns jobs newest-activity first, together with the total number
// of rows matching the filter so the UI can paginate.
func (s *Store) ListJobs(ctx context.Context, f JobFilter) (jobs []Job, total int, err error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 50
	}
	if f.Offset < 0 {
		f.Offset = 0
	}

	var (
		conditions []string
		args       []any
	)
	add := func(clause string, value any) {
		args = append(args, value)
		conditions = append(conditions, fmt.Sprintf(clause, len(args)))
	}

	if f.CrawlID != nil {
		add("u.crawl_id = $%d", *f.CrawlID)
	}
	if len(f.States) > 0 {
		states := make([]string, 0, len(f.States))
		for _, st := range f.States {
			states = append(states, string(st))
		}
		add("("+jobStateExpr+") = ANY($%d)", states)
	}
	if f.Domain != "" {
		add("u.domain = $%d", strings.ToLower(f.Domain))
	}
	if f.Search != "" {
		add("u.normalized_url ILIKE $%d", "%"+f.Search+"%")
	}

	where := ""
	if len(conditions) > 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM urls u`+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}

	args = append(args, f.Limit, f.Offset)
	query := `
		SELECT u.id, u.crawl_id, u.normalized_url, u.domain, u.parent_url,
		       (` + jobStateExpr + `) AS job_state, u.status, u.depth, u.retry_count,
		       u.http_status, u.content_type, u.worker_id, u.last_error,
		       u.discovered_at, u.updated_at, u.crawled_at
		FROM urls u` + where + `
		ORDER BY u.updated_at DESC
		LIMIT $` + fmt.Sprint(len(args)-1) + ` OFFSET $` + fmt.Sprint(len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs = make([]Job, 0, f.Limit)
	for rows.Next() {
		var j Job
		var state string
		if err := rows.Scan(&j.ID, &j.CrawlID, &j.URL, &j.Domain, &j.ParentURL,
			&state, &j.URLStatus, &j.Depth, &j.Attempts, &j.HTTPStatus, &j.ContentType,
			&j.WorkerID, &j.Error, &j.DiscoveredAt, &j.UpdatedAt, &j.CrawledAt); err != nil {
			return nil, 0, fmt.Errorf("scan job: %w", err)
		}
		j.State = JobState(state)
		jobs = append(jobs, j)
	}
	return jobs, total, rows.Err()
}

// CountJobsByState returns the size of each job bucket, optionally for a single
// crawl.
func (s *Store) CountJobsByState(ctx context.Context, crawlID *uuid.UUID) (map[JobState]int, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	query := `SELECT (` + jobStateExpr + `) AS job_state, count(*) FROM urls u`
	var args []any
	if crawlID != nil {
		query += ` WHERE u.crawl_id = $1`
		args = append(args, *crawlID)
	}
	query += ` GROUP BY job_state`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("count jobs by state: %w", err)
	}
	defer rows.Close()

	out := map[JobState]int{
		JobPending: 0, JobRetrying: 0, JobProcessing: 0,
		JobCompleted: 0, JobFailed: 0, JobDeadLetter: 0, JobSkipped: 0,
	}
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return nil, fmt.Errorf("scan job count: %w", err)
		}
		out[JobState(state)] = n
	}
	return out, rows.Err()
}

// DomainStat is a per-domain roll-up used by the dashboard and search filters.
type DomainStat struct {
	Domain  string `json:"domain"`
	Crawled int    `json:"crawled"`
	Failed  int    `json:"failed"`
	Total   int    `json:"total"`
}

// TopDomains returns the busiest domains by number of discovered URLs.
func (s *Store) TopDomains(ctx context.Context, limit int) ([]DomainStat, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	if limit <= 0 || limit > 100 {
		limit = 10
	}
	rows, err := s.pool.Query(ctx, `
		SELECT domain,
		       count(*) FILTER (WHERE status = 'crawled'),
		       count(*) FILTER (WHERE status IN ('failed','dead_letter')),
		       count(*)
		FROM urls
		GROUP BY domain
		ORDER BY count(*) DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("top domains: %w", err)
	}
	defer rows.Close()

	out := make([]DomainStat, 0, limit)
	for rows.Next() {
		var d DomainStat
		if err := rows.Scan(&d.Domain, &d.Crawled, &d.Failed, &d.Total); err != nil {
			return nil, fmt.Errorf("scan domain stat: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// CountActiveWorkersForCrawl reports how many distinct workers currently hold a
// job for a crawl.
func (s *Store) CountActiveWorkersForCrawl(ctx context.Context, crawlID uuid.UUID) (int, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()

	var n int
	err := s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT worker_id)
		FROM urls
		WHERE crawl_id = $1 AND status = 'crawling' AND worker_id <> ''`, crawlID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count active workers for crawl: %w", err)
	}
	return n, nil
}

// ParseJobStates validates and converts raw query-string states.
func ParseJobStates(raw []string) []JobState {
	valid := map[JobState]bool{
		JobPending: true, JobRetrying: true, JobProcessing: true,
		JobCompleted: true, JobFailed: true, JobDeadLetter: true, JobSkipped: true,
	}
	out := make([]JobState, 0, len(raw))
	for _, r := range raw {
		for _, part := range strings.Split(r, ",") {
			state := JobState(strings.ToLower(strings.TrimSpace(part)))
			if valid[state] {
				out = append(out, state)
			}
		}
	}
	return out
}

// urlStatusNames exposes the durable statuses for API validation.
var urlStatusNames = []models.URLStatus{
	models.URLPending, models.URLCrawling, models.URLCrawled,
	models.URLFailed, models.URLSkipped, models.URLDeadLetter,
}

// URLStatuses returns every URL status the pipeline can produce.
func URLStatuses() []models.URLStatus { return urlStatusNames }
