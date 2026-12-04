package crawler

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/models"
	"github.com/saditya/distributed-crawler/internal/ratelimit"
	"github.com/saditya/distributed-crawler/internal/robots"
	"github.com/saditya/distributed-crawler/internal/store"
	"github.com/saditya/distributed-crawler/internal/urlutil"
)

// maxInlineDelay bounds how long a worker will block for a retry backoff or a
// rate-limit token before handing the URL back to Kafka. Blocking longer would
// stall the partition and risk a consumer-group rebalance.
const maxInlineDelay = 30 * time.Second

// Worker consumes URLs from Kafka, fetches and extracts them, and publishes the
// results. Every instance is stateless: all shared state lives in Redis and
// PostgreSQL, so replicas can be added or removed at any time.
type Worker struct {
	id       string
	hostname string
	cfg      *config.Config

	store    *store.Store
	cache    *cache.Client
	limiter  *ratelimit.Limiter
	robots   *robots.Checker
	fetcher  *Fetcher
	producer *messaging.Producer
	consumer *messaging.Consumer
	log      *slog.Logger

	startedAt  time.Time
	processed  atomic.Int64
	failedJobs atomic.Int64
	currentJob atomic.Pointer[string]
}

// Deps bundles the infrastructure clients a worker needs.
type Deps struct {
	Store    *store.Store
	Cache    *cache.Client
	Limiter  *ratelimit.Limiter
	Robots   *robots.Checker
	Fetcher  *Fetcher
	Producer *messaging.Producer
	Logger   *slog.Logger
}

// NewWorker wires a crawler worker and its Kafka consumer group membership.
func NewWorker(cfg *config.Config, deps Deps) *Worker {
	hostname, _ := os.Hostname()
	w := &Worker{
		id:        cfg.InstanceID,
		hostname:  hostname,
		cfg:       cfg,
		store:     deps.Store,
		cache:     deps.Cache,
		limiter:   deps.Limiter,
		robots:    deps.Robots,
		fetcher:   deps.Fetcher,
		producer:  deps.Producer,
		log:       deps.Logger,
		startedAt: time.Now().UTC(),
	}
	w.consumer = messaging.NewConsumer(messaging.ConsumerConfig{
		Brokers:     cfg.Kafka.Brokers,
		Topic:       cfg.Kafka.CrawlURLsTopic,
		GroupID:     cfg.Kafka.CrawlerGroupID,
		Concurrency: cfg.Crawler.Concurrency,
		Logger:      deps.Logger,
	})
	return w
}

// Run consumes until ctx is cancelled and then reports the worker as stopped.
func (w *Worker) Run(ctx context.Context) error {
	go w.heartbeatLoop(ctx)

	w.log.Info("crawler worker started",
		slog.String("worker_id", w.id),
		slog.String("topic", w.cfg.Kafka.CrawlURLsTopic),
		slog.String("group", w.cfg.Kafka.CrawlerGroupID),
		slog.Int("concurrency", w.cfg.Crawler.Concurrency))

	err := w.consumer.Run(ctx, w.handle)

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	w.reportHeartbeat(shutdownCtx, models.WorkerStopped)
	return err
}

// Close releases the Kafka readers.
func (w *Worker) Close() error { return w.consumer.Close() }

func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.Crawler.HeartbeatInterval)
	defer ticker.Stop()

	w.reportHeartbeat(ctx, models.WorkerAlive)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.reportHeartbeat(ctx, models.WorkerAlive)
		}
	}
}

func (w *Worker) reportHeartbeat(ctx context.Context, status models.WorkerStatus) {
	job := ""
	if p := w.currentJob.Load(); p != nil {
		job = *p
	}
	err := w.store.Heartbeat(ctx, &models.Worker{
		ID:            w.id,
		Status:        status,
		Hostname:      w.hostname,
		CurrentJob:    job,
		ProcessedJobs: w.processed.Load(),
		FailedJobs:    w.failedJobs.Load(),
		StartedAt:     w.startedAt,
	})
	if err != nil && ctx.Err() == nil {
		w.log.Warn("heartbeat failed", slog.String("error", err.Error()))
	}
}

func (w *Worker) handle(ctx context.Context, msg kafkago.Message) error {
	var job models.CrawlURLMessage
	if err := json.Unmarshal(msg.Value, &job); err != nil {
		// A message we cannot even parse can never succeed: drop it rather
		// than blocking the partition forever.
		w.log.Error("undecodable crawl message dropped",
			slog.String("error", err.Error()),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset))
		return nil
	}

	log := w.log.With(
		slog.String("worker_id", w.id),
		slog.String("crawl_id", job.CrawlID.String()),
		slog.String("url", job.URL),
		slog.Int("depth", job.Depth),
		slog.Int("attempt", job.Attempt))

	w.setCurrentJob(job.URL)
	defer w.setCurrentJob("")

	start := time.Now()
	err := w.process(ctx, job, log)
	metrics.CrawlLatencySeconds.Observe(time.Since(start).Seconds())

	if err != nil {
		w.failedJobs.Add(1)
		metrics.WorkerJobsFailed.WithLabelValues(w.id).Inc()
		return err
	}
	w.processed.Add(1)
	metrics.WorkerJobsTotal.WithLabelValues(w.id).Inc()
	return nil
}

func (w *Worker) setCurrentJob(u string) {
	if u == "" {
		w.currentJob.Store(nil)
		return
	}
	w.currentJob.Store(&u)
}

// process runs the full pipeline for one URL. It returns an error only for
// infrastructure failures worth retrying at the Kafka level; crawl failures are
// converted into retries, dead-letter messages or result events.
func (w *Worker) process(ctx context.Context, job models.CrawlURLMessage, log *slog.Logger) error {
	crawlID := job.CrawlID.String()

	cancelled, err := w.cache.IsCancelled(ctx, crawlID)
	if err != nil {
		return err
	}
	if cancelled {
		log.Info("skipping url, crawl cancelled")
		return w.skipURL(ctx, job, "cancelled", "crawl cancelled")
	}

	// Kafka has no delayed delivery, so backoff is honoured here: short waits
	// are slept inline, long ones go back on the topic.
	if wait := time.Until(job.NotBefore); wait > 0 {
		if wait > maxInlineDelay {
			return w.requeue(ctx, job, job.Attempt)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}

	parsed, err := urlutil.Parse(job.URL)
	if err != nil {
		log.Warn("invalid url discarded", slog.String("error", err.Error()))
		return w.skipURL(ctx, job, "invalid_url", err.Error())
	}
	if err := urlutil.Validate(parsed, w.cfg.Crawler.AllowPrivateHosts); err != nil {
		log.Warn("url rejected by safety policy", slog.String("error", err.Error()))
		return w.skipURL(ctx, job, "blocked", err.Error())
	}
	if job.Depth > effectiveMaxDepth(job, w.cfg) {
		return w.skipURL(ctx, job, "max_depth", "beyond max depth")
	}
	if !urlutil.DomainAllowed(parsed.Domain, job.AllowedDomains) {
		return w.skipURL(ctx, job, "domain_not_allowed", "domain not allowed")
	}

	urlID, _, err := w.store.UpsertURL(ctx, &models.URL{
		CrawlID:       job.CrawlID,
		URL:           parsed.Normalized,
		NormalizedURL: parsed.Normalized,
		Domain:        parsed.Domain,
		ParentURL:     job.ParentURL,
		Status:        models.URLPending,
		Depth:         job.Depth,
	})
	if err != nil {
		return err
	}
	// Kafka delivers at least once, and the reconciler may republish a URL it
	// believes was lost, so the same URL can arrive more than once. Only the
	// delivery that wins the pending -> crawling transition does the work.
	claimed, err := w.store.ClaimURLForCrawl(ctx, urlID, w.id)
	if err != nil {
		return err
	}
	if !claimed {
		log.Debug("duplicate delivery, url already claimed or finished")
		metrics.PagesSkippedTotal.WithLabelValues("duplicate").Inc()
		return nil
	}

	if w.cfg.Crawler.RespectRobots {
		decision, err := w.robots.Check(ctx, parsed.Parsed)
		if err != nil {
			return err
		}
		if !decision.Allowed {
			log.Info("url disallowed by robots.txt")
			metrics.RobotsBlockedTotal.Inc()
			metrics.PagesSkippedTotal.WithLabelValues("robots").Inc()
			_ = w.store.MarkURLOutcome(ctx, urlID, models.URLSkipped, 0, job.Attempt, "disallowed by robots.txt")
			return w.finishURL(ctx, job, models.OutcomeSkipped, 0, "", "", "disallowed by robots.txt", 0)
		}
		if decision.CrawlDelay > 0 {
			ok, err := w.limiter.Wait(ctx, parsed.Domain,
				w.limiter.RateForCrawlDelay(decision.CrawlDelay), 1, w.cfg.Crawler.RateMaxWait)
			if err != nil {
				return err
			}
			if !ok {
				// Release the claim before requeueing. Leaving the row in
				// 'crawling' would let the stale-job reconciler republish a
				// second copy while this one is still queued.
				metrics.RateLimitRequeues.Inc()
				_ = w.store.MarkURLOutcome(ctx, urlID, models.URLPending, 0, job.Attempt, "crawl-delay rate limited")
				return w.requeue(ctx, job, job.Attempt)
			}
		}
	}

	metrics.RateLimitWaits.WithLabelValues(parsed.Domain).Inc()
	allowed, err := w.limiter.Wait(ctx, parsed.Domain,
		w.cfg.Crawler.RateLimit, w.cfg.Crawler.RateBurst, w.cfg.Crawler.RateMaxWait)
	if err != nil {
		return err
	}
	if !allowed {
		// Hand the URL back to Kafka so this worker can serve another domain
		// instead of idling on a saturated one.
		log.Debug("rate limited, requeueing", slog.String("domain", parsed.Domain))
		metrics.RateLimitRequeues.Inc()
		_ = w.store.MarkURLOutcome(ctx, urlID, models.URLPending, 0, job.Attempt, "rate limited")
		return w.requeue(ctx, job, job.Attempt)
	}

	resp, fetchErr := w.fetcher.Fetch(ctx, parsed.Parsed)
	if fetchErr != nil {
		return w.handleFetchFailure(ctx, job, urlID, parsed, resp, fetchErr, log)
	}

	doc, err := Extract(resp.FinalURL, resp.Body, ExtractOptions{
		MaxTextBytes: w.cfg.Crawler.MaxTextBytes,
		MaxLinks:     w.cfg.Crawler.MaxLinksPerPage,
	})
	if err != nil {
		metrics.PagesFailedTotal.WithLabelValues(parsed.Domain, "extract").Inc()
		_ = w.store.MarkURLOutcome(ctx, urlID, models.URLFailed, resp.StatusCode, job.Attempt, err.Error())
		return w.finishURL(ctx, job, models.OutcomeFailed, resp.StatusCode, resp.ContentType, "", err.Error(), 0)
	}

	pageID, changed, err := w.store.UpsertPage(ctx, &models.Page{
		URLID:         urlID,
		CrawlID:       job.CrawlID,
		URL:           parsed.Normalized,
		NormalizedURL: parsed.Normalized,
		Domain:        parsed.Domain,
		Title:         doc.Title,
		Description:   doc.Description,
		Headings:      doc.Headings,
		TextContent:   doc.Text,
		WordCount:     doc.WordCount,
		HTTPStatus:    resp.StatusCode,
		ContentType:   resp.ContentType,
		ContentHash:   doc.ContentHash,
	})
	if err != nil {
		return err
	}

	// Children must be persisted as 'pending' before the parent leaves
	// 'crawling'. Completion is decided purely from PostgreSQL ("no pending or
	// crawling rows"), so this ordering guarantees there is never a moment where
	// the crawl looks drained while it still has work to discover.
	discovered, err := w.enqueueLinks(ctx, job, parsed, doc, log)
	if err != nil {
		return err
	}
	if err := w.store.MarkURLCrawled(ctx, urlID, resp.StatusCode, resp.ContentType); err != nil {
		return err
	}

	if !doc.NoIndex && changed {
		if err := w.producer.Publish(ctx, w.cfg.Kafka.IndexTopic, parsed.Normalized, models.IndexPageMessage{
			CrawlID:     job.CrawlID,
			URLID:       urlID,
			PageID:      pageID,
			URL:         parsed.Normalized,
			Domain:      parsed.Domain,
			Title:       doc.Title,
			Description: doc.Description,
			Headings:    doc.Headings,
			Content:     doc.Text,
			WordCount:   doc.WordCount,
			HTTPStatus:  resp.StatusCode,
			ContentType: resp.ContentType,
			ContentHash: doc.ContentHash,
			CrawledAt:   time.Now().UTC(),
		}); err != nil {
			return err
		}
	}

	metrics.PagesCrawledTotal.WithLabelValues(parsed.Domain).Inc()
	log.Info("page crawled successfully",
		slog.Int("http_status", resp.StatusCode),
		slog.Int("word_count", doc.WordCount),
		slog.Int("links_enqueued", discovered),
		slog.Bool("content_changed", changed),
		slog.Duration("fetch_duration", resp.Elapsed))

	return w.finishURL(ctx, job, models.OutcomeCrawled, resp.StatusCode, resp.ContentType, doc.ContentHash, "", discovered)
}

func (w *Worker) handleFetchFailure(
	ctx context.Context,
	job models.CrawlURLMessage,
	urlID int64,
	parsed *urlutil.URL,
	resp *Response,
	fetchErr error,
	log *slog.Logger,
) error {
	status := 0
	contentType := ""
	if resp != nil {
		status = resp.StatusCode
		contentType = resp.ContentType
	}

	if Retryable(fetchErr) && job.Attempt < w.cfg.Crawler.MaxRetries {
		next := job.Attempt + 1
		delay := BackoffWithJitter(next, w.cfg.Crawler.RetryBaseDelay, w.cfg.Crawler.RetryMaxDelay)
		log.Warn("transient crawl failure, scheduling retry",
			slog.String("error", fetchErr.Error()),
			slog.Int("next_attempt", next),
			slog.Duration("delay", delay))

		metrics.RetriesTotal.Inc()
		metrics.PagesFailedTotal.WithLabelValues(parsed.Domain, "transient").Inc()
		_ = w.store.MarkURLOutcome(ctx, urlID, models.URLPending, status, next, fetchErr.Error())

		retry := job
		retry.Attempt = next
		retry.NotBefore = time.Now().Add(delay)
		return w.publishURL(ctx, retry)
	}

	permanent := !Retryable(fetchErr)
	reason := "permanent"
	if !permanent {
		reason = "retries_exhausted"
	}
	log.Error("crawl failed permanently",
		slog.String("error", fetchErr.Error()),
		slog.String("reason", reason))

	metrics.PagesFailedTotal.WithLabelValues(parsed.Domain, reason).Inc()
	metrics.DeadLetterTotal.Inc()

	_ = w.store.MarkURLOutcome(ctx, urlID, models.URLDeadLetter, status, job.Attempt, fetchErr.Error())

	if err := w.producer.Publish(ctx, w.cfg.Kafka.DeadLetterTopic, job.NormalizedURL, models.DeadLetterMessage{
		CrawlID:   job.CrawlID,
		Original:  job,
		Reason:    fetchErr.Error(),
		Attempts:  job.Attempt + 1,
		FailedAt:  time.Now().UTC(),
		WorkerID:  w.id,
		Permanent: permanent,
	}); err != nil {
		return err
	}
	return w.finishURL(ctx, job, models.OutcomeDeadLetter, status, contentType, "", fetchErr.Error(), 0)
}

// enqueueLinks claims, persists and publishes the links found on a page.
func (w *Worker) enqueueLinks(ctx context.Context, job models.CrawlURLMessage, parent *urlutil.URL, doc *Document, log *slog.Logger) (int, error) {
	childDepth := job.Depth + 1
	if childDepth > effectiveMaxDepth(job, w.cfg) {
		return 0, nil
	}

	crawlID := job.CrawlID.String()
	var (
		keys     []string
		payloads []any
		claimed  []string
	)

	for _, link := range doc.Links {
		if !urlutil.DomainAllowed(link.Domain, job.AllowedDomains) {
			continue
		}
		if err := urlutil.Validate(link, w.cfg.Crawler.AllowPrivateHosts); err != nil {
			continue
		}

		// One atomic Redis operation both deduplicates the URL across every
		// worker and reserves a slot of the crawl's page budget.
		result, err := w.cache.ClaimURL(ctx, crawlID, link.Normalized, job.MaxPages)
		if err != nil {
			return 0, err
		}
		switch result {
		case cache.ClaimDuplicate:
			metrics.DedupHitsTotal.Inc()
			continue
		case cache.ClaimBudgetExhausted:
			log.Debug("page budget exhausted, stopping link discovery")
			metrics.PagesSkippedTotal.WithLabelValues("max_pages").Inc()
			return w.publishClaimed(ctx, crawlID, keys, payloads, claimed)
		}

		if _, _, err := w.store.UpsertURL(ctx, &models.URL{
			CrawlID:       job.CrawlID,
			URL:           link.Normalized,
			NormalizedURL: link.Normalized,
			Domain:        link.Domain,
			ParentURL:     parent.Normalized,
			Status:        models.URLPending,
			Depth:         childDepth,
		}); err != nil {
			_ = w.cache.ReleaseURL(ctx, crawlID, link.Normalized)
			return 0, err
		}

		claimed = append(claimed, link.Normalized)
		keys = append(keys, link.Normalized)
		payloads = append(payloads, models.CrawlURLMessage{
			CrawlID:        job.CrawlID,
			URL:            link.Normalized,
			NormalizedURL:  link.Normalized,
			Domain:         link.Domain,
			ParentURL:      parent.Normalized,
			Depth:          childDepth,
			MaxDepth:       job.MaxDepth,
			MaxPages:       job.MaxPages,
			AllowedDomains: job.AllowedDomains,
			CreatedAt:      time.Now().UTC(),
		})
	}

	return w.publishClaimed(ctx, crawlID, keys, payloads, claimed)
}

// publishClaimed publishes the claimed children. Their rows already exist as
// 'pending', so even if this publish is lost the reconciler can recover them.
func (w *Worker) publishClaimed(ctx context.Context, crawlID string, keys []string, payloads []any, claimed []string) (int, error) {
	if len(payloads) == 0 {
		return 0, nil
	}
	if err := w.producer.PublishBatch(ctx, w.cfg.Kafka.CrawlURLsTopic, keys, payloads); err != nil {
		// Release the claims so a Kafka-level retry of this message
		// re-discovers the same links instead of losing them.
		for _, u := range claimed {
			_ = w.cache.ReleaseURL(ctx, crawlID, u)
		}
		return 0, err
	}
	metrics.URLsDiscoveredTotal.Add(float64(len(payloads)))
	return len(payloads), nil
}

// requeue puts a URL back on the crawl topic without consuming a retry budget.
func (w *Worker) requeue(ctx context.Context, job models.CrawlURLMessage, attempt int) error {
	job.Attempt = attempt
	if job.NotBefore.Before(time.Now()) {
		job.NotBefore = time.Now().Add(500 * time.Millisecond)
	}
	return w.publishURL(ctx, job)
}

func (w *Worker) publishURL(ctx context.Context, job models.CrawlURLMessage) error {
	return w.producer.Publish(ctx, w.cfg.Kafka.CrawlURLsTopic, job.NormalizedURL, job)
}

// skipURL records that a URL will not be crawled. The row is marked 'skipped'
// in PostgreSQL so it cannot hold the crawl open as a 'pending' leftover.
func (w *Worker) skipURL(ctx context.Context, job models.CrawlURLMessage, metricReason, reason string) error {
	metrics.PagesSkippedTotal.WithLabelValues(metricReason).Inc()
	if err := w.store.MarkURLSkippedByKey(ctx, job.CrawlID, job.NormalizedURL, reason); err != nil {
		return err
	}
	return w.finishURL(ctx, job, models.OutcomeSkipped, 0, "", "", reason, 0)
}

// finishURL tells the scheduler that a URL reached a terminal state, which
// prompts it to check whether the crawl is complete. The durable outcome has
// already been written to PostgreSQL by the caller.
func (w *Worker) finishURL(
	ctx context.Context,
	job models.CrawlURLMessage,
	outcome models.ResultOutcome,
	httpStatus int,
	contentType, contentHash, errMsg string,
	discovered int,
) error {
	return w.producer.Publish(ctx, w.cfg.Kafka.ResultsTopic, job.CrawlID.String(), models.CrawlResultMessage{
		CrawlID:       job.CrawlID,
		URL:           job.URL,
		NormalizedURL: job.NormalizedURL,
		Domain:        job.Domain,
		Outcome:       outcome,
		Depth:         job.Depth,
		HTTPStatus:    httpStatus,
		ContentType:   contentType,
		ContentHash:   contentHash,
		Error:         errMsg,
		Discovered:    discovered,
		WorkerID:      w.id,
		CreatedAt:     time.Now().UTC(),
	})
}

func effectiveMaxDepth(job models.CrawlURLMessage, cfg *config.Config) int {
	if job.MaxDepth >= 0 {
		return job.MaxDepth
	}
	return cfg.Crawler.MaxDepth
}

// ParseSeed validates a seed URL supplied by an API client.
func ParseSeed(raw string, allowPrivate bool) (*urlutil.URL, error) {
	parsed, err := urlutil.Parse(raw)
	if err != nil {
		return nil, err
	}
	if err := urlutil.Validate(parsed, allowPrivate); err != nil {
		return nil, err
	}
	return parsed, nil
}
