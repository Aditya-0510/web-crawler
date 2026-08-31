// Package models contains the domain entities persisted in PostgreSQL and the
// message contracts exchanged over Kafka.
package models

import (
	"time"

	"github.com/google/uuid"
)

// CrawlStatus is a state of the crawl state machine:
//
//	QUEUED -> RUNNING -> COMPLETED
//	            |  \-> FAILED
//	            \----> CANCELLED
type CrawlStatus string

const (
	CrawlQueued    CrawlStatus = "queued"
	CrawlRunning   CrawlStatus = "running"
	CrawlCompleted CrawlStatus = "completed"
	CrawlFailed    CrawlStatus = "failed"
	CrawlCancelled CrawlStatus = "cancelled"
)

// Terminal reports whether no further work will be scheduled for the crawl.
func (s CrawlStatus) Terminal() bool {
	switch s {
	case CrawlCompleted, CrawlFailed, CrawlCancelled:
		return true
	default:
		return false
	}
}

// CanTransitionTo encodes the legal edges of the crawl state machine.
func (s CrawlStatus) CanTransitionTo(next CrawlStatus) bool {
	switch s {
	case CrawlQueued:
		return next == CrawlRunning || next == CrawlCancelled || next == CrawlFailed || next == CrawlCompleted
	case CrawlRunning:
		return next == CrawlCompleted || next == CrawlFailed || next == CrawlCancelled
	default:
		return false
	}
}

// URLStatus is the lifecycle of a single URL inside a crawl.
type URLStatus string

const (
	URLPending   URLStatus = "pending"
	URLCrawling  URLStatus = "crawling"
	URLCrawled   URLStatus = "crawled"
	URLFailed    URLStatus = "failed"
	URLSkipped   URLStatus = "skipped"
	URLDeadLetter URLStatus = "dead_letter"
)

// Crawl is a user-submitted crawl job.
type Crawl struct {
	ID             uuid.UUID   `json:"id"`
	Status         CrawlStatus `json:"status"`
	SeedURLs       []string    `json:"seed_urls"`
	AllowedDomains []string    `json:"allowed_domains,omitempty"`
	MaxDepth       int         `json:"max_depth"`
	MaxPages       int         `json:"max_pages"`
	PagesDiscovered int        `json:"pages_discovered"`
	PagesCrawled   int         `json:"pages_crawled"`
	PagesFailed    int         `json:"pages_failed"`
	PagesIndexed   int         `json:"pages_indexed"`
	Error          string      `json:"error,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	StartedAt      *time.Time  `json:"started_at,omitempty"`
	CompletedAt    *time.Time  `json:"completed_at,omitempty"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

// URL is a discovered URL belonging to a crawl.
type URL struct {
	ID            int64      `json:"id"`
	CrawlID       uuid.UUID  `json:"crawl_id"`
	URL           string     `json:"url"`
	NormalizedURL string     `json:"normalized_url"`
	Domain        string     `json:"domain"`
	ParentURL     string     `json:"parent_url,omitempty"`
	Status        URLStatus  `json:"status"`
	Depth         int        `json:"depth"`
	HTTPStatus    int        `json:"http_status,omitempty"`
	ContentType   string     `json:"content_type,omitempty"`
	RetryCount    int        `json:"retry_count"`
	LastError     string     `json:"last_error,omitempty"`
	DiscoveredAt  time.Time  `json:"discovered_at"`
	CrawledAt     *time.Time `json:"crawled_at,omitempty"`
}

// Page is the extracted content of a successfully crawled URL.
type Page struct {
	ID            int64      `json:"id"`
	URLID         int64      `json:"url_id"`
	CrawlID       uuid.UUID  `json:"crawl_id"`
	URL           string     `json:"url"`
	NormalizedURL string     `json:"normalized_url"`
	Domain        string     `json:"domain"`
	Title       string     `json:"title"`
	Description string     `json:"description"`
	Headings    []string   `json:"headings"`
	TextContent string     `json:"text_content"`
	WordCount   int        `json:"word_count"`
	HTTPStatus  int        `json:"http_status"`
	ContentType string     `json:"content_type"`
	ContentHash string     `json:"content_hash"`
	CrawledAt   time.Time  `json:"crawled_at"`
	IndexedAt   *time.Time `json:"indexed_at,omitempty"`
}

// WorkerStatus reports liveness of a crawler worker.
type WorkerStatus string

const (
	WorkerAlive   WorkerStatus = "alive"
	WorkerStale   WorkerStatus = "stale"
	WorkerStopped WorkerStatus = "stopped"
)

// Worker is a heartbeat record for a crawler worker instance.
type Worker struct {
	ID            string       `json:"worker_id"`
	Status        WorkerStatus `json:"status"`
	Hostname      string       `json:"hostname"`
	CurrentJob    string       `json:"current_job,omitempty"`
	ProcessedJobs int64        `json:"processed_jobs"`
	FailedJobs    int64        `json:"failed_jobs"`
	StartedAt     time.Time    `json:"started_at"`
	LastHeartbeat time.Time    `json:"last_heartbeat"`
}

// ---------------------------------------------------------------------------
// Kafka message contracts
// ---------------------------------------------------------------------------

// JobCommand is the type of a crawl-jobs control message.
type JobCommand string

const (
	JobStart  JobCommand = "start"
	JobCancel JobCommand = "cancel"
)

// CrawlJobMessage is published by the API to the crawl-jobs topic and consumed
// by the scheduler, which owns the crawl lifecycle.
type CrawlJobMessage struct {
	Command        JobCommand `json:"command"`
	CrawlID        uuid.UUID  `json:"crawl_id"`
	SeedURLs       []string   `json:"seed_urls,omitempty"`
	AllowedDomains []string   `json:"allowed_domains,omitempty"`
	MaxDepth       int        `json:"max_depth,omitempty"`
	MaxPages       int        `json:"max_pages,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
}

// CrawlURLMessage is a unit of crawl work on the crawl-urls topic.
type CrawlURLMessage struct {
	CrawlID        uuid.UUID `json:"crawl_id"`
	URL            string    `json:"url"`
	NormalizedURL  string    `json:"normalized_url"`
	Domain         string    `json:"domain"`
	ParentURL      string    `json:"parent_url,omitempty"`
	Depth          int       `json:"depth"`
	MaxDepth       int       `json:"max_depth"`
	MaxPages       int       `json:"max_pages"`
	AllowedDomains []string  `json:"allowed_domains,omitempty"`
	Attempt        int       `json:"attempt"`
	// NotBefore implements retry backoff: Kafka has no delayed delivery, so the
	// consumer waits (or requeues) until this instant has passed.
	NotBefore time.Time `json:"not_before,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// ResultOutcome classifies the terminal state of one crawl attempt.
type ResultOutcome string

const (
	OutcomeCrawled    ResultOutcome = "crawled"
	OutcomeSkipped    ResultOutcome = "skipped"
	OutcomeFailed     ResultOutcome = "failed"
	OutcomeDeadLetter ResultOutcome = "dead_letter"
	OutcomeDiscovered ResultOutcome = "discovered"
	OutcomeIndexed    ResultOutcome = "indexed"
)

// CrawlResultMessage reports the outcome of processing one URL. The scheduler
// consumes these to maintain crawl counters and detect completion.
type CrawlResultMessage struct {
	CrawlID       uuid.UUID     `json:"crawl_id"`
	URL           string        `json:"url"`
	NormalizedURL string        `json:"normalized_url"`
	Domain        string        `json:"domain"`
	Outcome       ResultOutcome `json:"outcome"`
	Depth         int           `json:"depth"`
	HTTPStatus    int           `json:"http_status,omitempty"`
	ContentType   string        `json:"content_type,omitempty"`
	ContentHash   string        `json:"content_hash,omitempty"`
	Error         string        `json:"error,omitempty"`
	// Discovered is the number of new URLs enqueued from this page.
	Discovered int `json:"discovered"`
	// InFlightDelta lets the scheduler track outstanding work: +N when URLs are
	// enqueued, -1 when a URL reaches a terminal state.
	WorkerID  string        `json:"worker_id,omitempty"`
	Duration  time.Duration `json:"duration_ns,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
}

// IndexPageMessage carries an extracted page to the indexer.
type IndexPageMessage struct {
	CrawlID     uuid.UUID `json:"crawl_id"`
	URLID       int64     `json:"url_id"`
	PageID      int64     `json:"page_id"`
	URL         string    `json:"url"`
	Domain      string    `json:"domain"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Headings    []string  `json:"headings"`
	Content     string    `json:"content"`
	WordCount   int       `json:"word_count"`
	HTTPStatus  int       `json:"http_status"`
	ContentType string    `json:"content_type"`
	ContentHash string    `json:"content_hash"`
	CrawledAt   time.Time `json:"crawled_at"`
}

// DeadLetterMessage records a permanently failed URL.
type DeadLetterMessage struct {
	CrawlID   uuid.UUID       `json:"crawl_id"`
	Original  CrawlURLMessage `json:"original"`
	Reason    string          `json:"reason"`
	Attempts  int             `json:"attempts"`
	FailedAt  time.Time       `json:"failed_at"`
	WorkerID  string          `json:"worker_id,omitempty"`
	Permanent bool            `json:"permanent"`
}

// SearchResult is one hit returned by the search service.
type SearchResult struct {
	URL       string    `json:"url"`
	Title     string    `json:"title"`
	Domain    string    `json:"domain"`
	Snippet   string    `json:"snippet"`
	Score     float64   `json:"score"`
	CrawlID   string    `json:"crawl_id,omitempty"`
	CrawledAt time.Time `json:"crawled_at"`
}

// SearchResponse is the payload of GET /api/v1/search.
type SearchResponse struct {
	Query    string         `json:"query"`
	Total    int64          `json:"total"`
	Page     int            `json:"page"`
	PageSize int            `json:"page_size"`
	TookMS   int64          `json:"took_ms"`
	Results  []SearchResult `json:"results"`
}
