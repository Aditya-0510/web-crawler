// Package metrics defines the Prometheus instrumentation shared by every
// service and exposes a /metrics HTTP handler.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry is the process-wide collector registry.
var Registry = prometheus.NewRegistry()

func newCounter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func newGauge(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
	Registry.MustRegister(g)
	return g
}

func newHistogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}

func newSimpleCounter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	Registry.MustRegister(c)
	return c
}

func newSimpleGauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
	Registry.MustRegister(g)
	return g
}

func newSimpleHistogram(name, help string, buckets []float64) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets})
	Registry.MustRegister(h)
	return h
}

var latencyBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// Crawler metrics.
var (
	PagesCrawledTotal   = newCounter("pages_crawled_total", "Pages successfully crawled.", "domain")
	PagesFailedTotal    = newCounter("pages_failed_total", "Crawl attempts that failed.", "domain", "reason")
	PagesSkippedTotal   = newCounter("pages_skipped_total", "URLs skipped before fetching.", "reason")
	CrawlLatencySeconds = newSimpleHistogram("crawl_latency_seconds", "End-to-end time to process one URL.", latencyBuckets)
	HTTPRequestsTotal   = newCounter("http_requests_total", "Outbound HTTP requests made by the crawler.", "status_class")
	HTTPRequestErrors   = newCounter("http_request_errors_total", "Outbound HTTP requests that errored.", "reason")
	URLsDiscoveredTotal = newSimpleCounter("urls_discovered_total", "URLs enqueued after link extraction.")
	DedupHitsTotal      = newSimpleCounter("dedup_hits_total", "URLs rejected by the Redis deduplication claim.")
	RateLimitWaits      = newCounter("rate_limit_waits_total", "Times a worker consulted the per-domain rate limiter.", "domain")
	RateLimitRequeues   = newSimpleCounter("rate_limit_requeues_total", "URLs requeued because the rate limit wait exceeded the budget.")
	RobotsBlockedTotal  = newSimpleCounter("robots_blocked_total", "URLs skipped because robots.txt disallows them.")
	RetriesTotal        = newSimpleCounter("crawl_retries_total", "Crawl attempts scheduled for retry.")
	DeadLetterTotal     = newSimpleCounter("crawl_dead_letter_total", "URLs sent to the dead-letter topic.")
	// StalledURLsReclaimedTotal counts pending URLs republished because their
	// crawl stopped making progress, i.e. their Kafka message was lost.
	StalledURLsReclaimedTotal = newSimpleCounter("stalled_urls_reclaimed_total", "Pending URLs republished after their crawl stalled.")
)

// Kafka metrics.
var (
	MessagesProcessedTotal = newCounter("messages_processed_total", "Kafka messages processed successfully.", "topic", "group")
	MessagesFailedTotal    = newCounter("messages_failed_total", "Kafka messages that failed processing.", "topic", "group")
	MessagesPublishedTotal = newCounter("messages_published_total", "Kafka messages published.", "topic")
	ConsumerLag            = newGauge("consumer_lag", "Reported consumer lag per topic/partition.", "topic", "group", "partition")
)

// Worker metrics.
var (
	ActiveWorkers      = newSimpleGauge("active_workers", "Workers with a fresh heartbeat.")
	WorkerJobsTotal    = newCounter("worker_jobs_processed_total", "Jobs processed by this worker.", "worker_id")
	WorkerJobsFailed   = newCounter("worker_jobs_failed_total", "Jobs failed by this worker.", "worker_id")
	WorkerHeartbeatAge = newGauge("worker_heartbeat_age_seconds", "Seconds since a worker last reported.", "worker_id")
)

// Indexer metrics.
var (
	PagesIndexedTotal      = newSimpleCounter("pages_indexed_total", "Documents written to OpenSearch.")
	IndexingErrorsTotal    = newCounter("indexing_errors_total", "Failed indexing operations.", "reason")
	IndexingSkippedTotal   = newSimpleCounter("indexing_skipped_total", "Documents skipped because content was unchanged.")
	IndexingLatencySeconds = newSimpleHistogram("indexing_latency_seconds", "Bulk indexing round-trip latency.", latencyBuckets)
)

// Search metrics.
var (
	SearchRequestsTotal  = newCounter("search_requests_total", "Search requests served.", "status")
	SearchErrorsTotal    = newCounter("search_errors_total", "Search requests that failed.", "reason")
	SearchLatencySeconds = newSimpleHistogram("search_latency_seconds", "Search request latency.", latencyBuckets)
)

// API metrics.
var (
	APIRequestsTotal  = newCounter("api_requests_total", "HTTP API requests.", "method", "route", "status")
	APILatencySeconds = newHistogram("api_request_duration_seconds", "HTTP API latency.", latencyBuckets, "method", "route")
)

// Scheduler metrics.
var (
	CrawlsCreatedTotal   = newSimpleCounter("crawls_created_total", "Crawl jobs accepted by the API.")
	CrawlsCompletedTotal = newCounter("crawls_completed_total", "Crawls that reached a terminal state.", "status")
	SeedsEnqueuedTotal   = newSimpleCounter("seed_urls_enqueued_total", "Seed URLs published by the scheduler.")
)

func init() {
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

// Handler returns the HTTP handler exposing the registry.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{Registry: Registry})
}

// StatusClass buckets an HTTP status code into 2xx/3xx/4xx/5xx.
func StatusClass(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 300 && code < 400:
		return "3xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500:
		return "5xx"
	default:
		return "unknown"
	}
}
