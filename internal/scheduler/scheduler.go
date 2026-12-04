// Package scheduler owns the crawl lifecycle: it turns API requests into Kafka
// work, keeps crawl statistics up to date, detects completion, recovers jobs
// lost to dead workers and ages out stale worker heartbeats.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/models"
	"github.com/saditya/distributed-crawler/internal/store"
	"github.com/saditya/distributed-crawler/internal/urlutil"
)

// Tunables for the background reconciler.
const (
	reconcileInterval = 5 * time.Second
	// staleJobTimeout is how long a URL may sit in 'crawling' before the
	// scheduler assumes its worker died and republishes the job.
	staleJobTimeout = 2 * time.Minute
	// workerStaleAfter is how long a worker may go without a heartbeat before
	// it is marked stale.
	workerStaleAfter  = 45 * time.Second
	staleReclaimLimit = 200
	// stalledCrawlTimeout is how long a running crawl may go without any URL
	// changing state before its remaining 'pending' URLs are treated as lost.
	stalledCrawlTimeout = 2 * time.Minute
	stalledReclaimLimit = 1000
)

// Scheduler consumes crawl-jobs and crawl-results and runs the reconciler.
type Scheduler struct {
	cfg      *config.Config
	store    *store.Store
	cache    *cache.Client
	producer *messaging.Producer
	log      *slog.Logger

	jobs    *messaging.Consumer
	results *messaging.Consumer
}

// New wires a scheduler.
func New(cfg *config.Config, st *store.Store, ch *cache.Client, producer *messaging.Producer, log *slog.Logger) *Scheduler {
	s := &Scheduler{cfg: cfg, store: st, cache: ch, producer: producer, log: log}
	s.jobs = messaging.NewConsumer(messaging.ConsumerConfig{
		Brokers:     cfg.Kafka.Brokers,
		Topic:       cfg.Kafka.CrawlJobsTopic,
		GroupID:     cfg.Kafka.SchedulerGroupID + "-jobs",
		Concurrency: 1,
		Logger:      log,
	})
	s.results = messaging.NewConsumer(messaging.ConsumerConfig{
		Brokers:     cfg.Kafka.Brokers,
		Topic:       cfg.Kafka.ResultsTopic,
		GroupID:     cfg.Kafka.SchedulerGroupID + "-results",
		Concurrency: 2,
		Logger:      log,
	})
	return s
}

// Run blocks until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		if err := s.jobs.Run(ctx, s.handleJob); err != nil {
			s.log.Error("job consumer stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := s.results.Run(ctx, s.handleResult); err != nil {
			s.log.Error("result consumer stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		s.reconcileLoop(ctx)
	}()

	s.log.Info("scheduler started",
		slog.String("jobs_topic", s.cfg.Kafka.CrawlJobsTopic),
		slog.String("results_topic", s.cfg.Kafka.ResultsTopic))

	wg.Wait()
	return nil
}

// Close releases Kafka readers.
func (s *Scheduler) Close() error {
	err := s.jobs.Close()
	if rerr := s.results.Close(); err == nil {
		err = rerr
	}
	return err
}

// ---------------------------------------------------------------------------
// crawl-jobs
// ---------------------------------------------------------------------------

func (s *Scheduler) handleJob(ctx context.Context, msg kafkago.Message) error {
	var job models.CrawlJobMessage
	if err := json.Unmarshal(msg.Value, &job); err != nil {
		s.log.Error("undecodable crawl job dropped", slog.String("error", err.Error()))
		return nil
	}
	log := s.log.With(slog.String("crawl_id", job.CrawlID.String()), slog.String("command", string(job.Command)))

	switch job.Command {
	case models.JobStart:
		return s.startCrawl(ctx, job, log)
	case models.JobCancel:
		return s.cancelCrawl(ctx, job.CrawlID, log)
	default:
		log.Warn("unknown crawl job command")
		return nil
	}
}

func (s *Scheduler) startCrawl(ctx context.Context, job models.CrawlJobMessage, log *slog.Logger) error {
	crawl, err := s.store.GetCrawl(ctx, job.CrawlID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			log.Warn("crawl not found, ignoring start command")
			return nil
		}
		return err
	}
	// Re-delivery of a start command must not restart a finished crawl. A
	// running crawl is still processed: that is a retry of a start whose seed
	// publish failed, and republishing the seeds is safe because workers drop
	// duplicate deliveries.
	if crawl.Status != models.CrawlQueued && crawl.Status != models.CrawlRunning {
		log.Info("crawl already finished, ignoring start command", slog.String("status", string(crawl.Status)))
		return nil
	}

	crawlID := job.CrawlID.String()
	var (
		keys     []string
		payloads []any
	)

	// Seeds are persisted as 'pending' before the crawl becomes 'running', so a
	// running crawl always has rows that the completion check and the
	// reconciler can see, even if the publish below is lost.
	for _, seed := range crawl.SeedURLs {
		parsed, err := urlutil.Parse(seed)
		if err != nil {
			log.Warn("invalid seed url skipped", slog.String("url", seed), slog.String("error", err.Error()))
			continue
		}
		result, err := s.cache.ClaimURL(ctx, crawlID, parsed.Normalized, crawl.MaxPages)
		if err != nil {
			return err
		}
		// ClaimDuplicate means an earlier attempt of this same start already
		// claimed the seed, so it is still published.
		if result == cache.ClaimBudgetExhausted {
			continue
		}
		if _, _, err := s.store.UpsertURL(ctx, &models.URL{
			CrawlID:       job.CrawlID,
			URL:           parsed.Normalized,
			NormalizedURL: parsed.Normalized,
			Domain:        parsed.Domain,
			Status:        models.URLPending,
			Depth:         0,
		}); err != nil {
			return err
		}
		keys = append(keys, parsed.Normalized)
		payloads = append(payloads, models.CrawlURLMessage{
			CrawlID:        job.CrawlID,
			URL:            parsed.Normalized,
			NormalizedURL:  parsed.Normalized,
			Domain:         parsed.Domain,
			Depth:          0,
			MaxDepth:       crawl.MaxDepth,
			MaxPages:       crawl.MaxPages,
			AllowedDomains: crawl.AllowedDomains,
			CreatedAt:      time.Now().UTC(),
		})
	}

	if len(payloads) == 0 {
		log.Warn("crawl has no usable seed urls, marking failed")
		moved, err := s.store.TransitionCrawl(ctx, job.CrawlID,
			[]models.CrawlStatus{models.CrawlQueued, models.CrawlRunning}, models.CrawlFailed, "no valid seed urls")
		if moved {
			metrics.CrawlsCompletedTotal.WithLabelValues(string(models.CrawlFailed)).Inc()
		}
		return err
	}

	if crawl.Status == models.CrawlQueued {
		moved, err := s.store.TransitionCrawl(ctx, job.CrawlID,
			[]models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
		if err != nil {
			return err
		}
		if !moved {
			// Cancelled in the meantime, or another scheduler replica won.
			log.Info("crawl start lost the race, not publishing seeds")
			return nil
		}
	}

	// If this fails the handler is retried and the seeds are republished. If
	// every retry fails, the seed rows are still 'pending' in PostgreSQL and the
	// reconciler republishes them once the crawl is seen to be stalled.
	if err := s.producer.PublishBatch(ctx, s.cfg.Kafka.CrawlURLsTopic, keys, payloads); err != nil {
		return err
	}

	metrics.SeedsEnqueuedTotal.Add(float64(len(payloads)))
	log.Info("crawl started", slog.Int("seeds_enqueued", len(payloads)),
		slog.Int("max_depth", crawl.MaxDepth), slog.Int("max_pages", crawl.MaxPages))
	return nil
}

func (s *Scheduler) cancelCrawl(ctx context.Context, crawlID uuid.UUID, log *slog.Logger) error {
	// The Redis flag stops workers immediately; the PostgreSQL transition makes
	// the decision durable.
	if err := s.cache.MarkCancelled(ctx, crawlID.String()); err != nil {
		return err
	}
	moved, err := s.store.TransitionCrawl(ctx, crawlID,
		[]models.CrawlStatus{models.CrawlQueued, models.CrawlRunning}, models.CrawlCancelled, "cancelled by user")
	if err != nil {
		return err
	}
	if moved {
		metrics.CrawlsCompletedTotal.WithLabelValues(string(models.CrawlCancelled)).Inc()
		log.Info("crawl cancelled")
	}
	return nil
}

// ---------------------------------------------------------------------------
// crawl-results
// ---------------------------------------------------------------------------

func (s *Scheduler) handleResult(ctx context.Context, msg kafkago.Message) error {
	var result models.CrawlResultMessage
	if err := json.Unmarshal(msg.Value, &result); err != nil {
		s.log.Error("undecodable crawl result dropped", slog.String("error", err.Error()))
		return nil
	}

	s.log.Debug("crawl result",
		slog.String("crawl_id", result.CrawlID.String()),
		slog.String("url", result.URL),
		slog.String("outcome", string(result.Outcome)),
		slog.Int("discovered", result.Discovered))

	// Counters are not recomputed here: that is a full count over the crawl's
	// URLs, and doing it per result makes a crawl quadratic in its size. The
	// reconciler refreshes them every few seconds, and the completion check
	// below is an index probe.
	return s.evaluateCompletion(ctx, result.CrawlID)
}

// evaluateCompletion finishes a crawl once PostgreSQL has no 'pending' or
// 'crawling' URL for it. That condition alone is sufficient because every URL
// row is written as 'pending' before its Kafka message is published, and a
// worker persists a page's children before marking the page itself crawled,
// so there is never a moment where outstanding work is invisible to this query.
func (s *Scheduler) evaluateCompletion(ctx context.Context, crawlID uuid.UUID) error {
	crawl, err := s.store.GetCrawl(ctx, crawlID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	if crawl.Status != models.CrawlRunning {
		return nil
	}

	active, err := s.store.HasActiveURLs(ctx, crawlID)
	if err != nil {
		return err
	}
	if active {
		return nil
	}

	// The crawl is drained; the full count runs once, not once per page.
	counts, err := s.store.CountURLsByStatus(ctx, crawlID)
	if err != nil {
		return err
	}

	next := models.CrawlCompleted
	errMsg := ""
	if counts[models.URLCrawled] == 0 {
		// Nothing at all could be fetched: that is a failed crawl, not a
		// successful empty one. A crawl with some failures still completes.
		next = models.CrawlFailed
		errMsg = "no pages could be crawled"
	}

	if err := s.store.RecomputeCrawlCounters(ctx, crawlID); err != nil {
		return err
	}
	moved, err := s.store.TransitionCrawl(ctx, crawlID,
		[]models.CrawlStatus{models.CrawlRunning}, next, errMsg)
	if err != nil {
		return err
	}
	if moved {
		metrics.CrawlsCompletedTotal.WithLabelValues(string(next)).Inc()
		s.log.Info("crawl finished",
			slog.String("crawl_id", crawlID.String()),
			slog.String("status", string(next)),
			slog.Int("crawled", counts[models.URLCrawled]),
			slog.Int("failed", counts[models.URLFailed]+counts[models.URLDeadLetter]))
	}
	return nil
}

// ---------------------------------------------------------------------------
// Reconciler
// ---------------------------------------------------------------------------

func (s *Scheduler) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcile(ctx)
		}
	}
}

func (s *Scheduler) reconcile(ctx context.Context) {
	if err := s.reclaimStaleJobs(ctx); err != nil {
		s.log.Error("reclaim stale jobs failed", slog.String("error", err.Error()))
	}
	if err := s.reclaimStalledCrawls(ctx); err != nil {
		s.log.Error("reclaim stalled crawls failed", slog.String("error", err.Error()))
	}
	if err := s.ageWorkers(ctx); err != nil {
		s.log.Error("worker ageing failed", slog.String("error", err.Error()))
	}

	crawls, err := s.store.ListCrawlsByStatus(ctx, models.CrawlRunning)
	if err != nil {
		s.log.Error("list running crawls failed", slog.String("error", err.Error()))
		return
	}
	for _, c := range crawls {
		if err := s.store.RecomputeCrawlCounters(ctx, c.ID); err != nil {
			s.log.Error("recompute counters failed", slog.String("error", err.Error()))
			continue
		}
		if err := s.evaluateCompletion(ctx, c.ID); err != nil {
			s.log.Error("completion check failed",
				slog.String("crawl_id", c.ID.String()), slog.String("error", err.Error()))
		}
	}
}

// reclaimStaleJobs republishes URLs whose owning worker vanished mid-flight.
func (s *Scheduler) reclaimStaleJobs(ctx context.Context) error {
	stale, err := s.store.ReclaimStaleURLs(ctx, staleJobTimeout, staleReclaimLimit)
	if err != nil {
		return err
	}
	return s.republish(ctx, stale, "reclaimed abandoned crawl job")
}

// reclaimStalledCrawls republishes 'pending' URLs of crawls that have made no
// progress for a while. Their messages were lost, typically because a consumer
// gave up on them during an outage, and without this the crawl would stay
// 'running' forever.
func (s *Scheduler) reclaimStalledCrawls(ctx context.Context) error {
	// The idle window must comfortably exceed the longest legitimate gap
	// between state changes, which is a retry backoff.
	idle := stalledCrawlTimeout
	if minIdle := 2 * s.cfg.Crawler.RetryMaxDelay; idle < minIdle {
		idle = minIdle
	}
	orphaned, err := s.store.ReclaimStalledURLs(ctx, idle, stalledReclaimLimit)
	if err != nil {
		return err
	}
	if len(orphaned) > 0 {
		metrics.StalledURLsReclaimedTotal.Add(float64(len(orphaned)))
	}
	return s.republish(ctx, orphaned, "republished orphaned url of stalled crawl")
}

func (s *Scheduler) republish(ctx context.Context, urls []store.StaleURL, logMsg string) error {
	for _, u := range urls {
		msg := models.CrawlURLMessage{
			CrawlID:        u.CrawlID,
			URL:            u.NormalizedURL,
			NormalizedURL:  u.NormalizedURL,
			Domain:         u.Domain,
			ParentURL:      u.ParentURL,
			Depth:          u.Depth,
			MaxDepth:       u.MaxDepth,
			MaxPages:       u.MaxPages,
			AllowedDomains: u.AllowedDomains,
			Attempt:        u.RetryCount,
			CreatedAt:      time.Now().UTC(),
		}
		if err := s.producer.Publish(ctx, s.cfg.Kafka.CrawlURLsTopic, u.NormalizedURL, msg); err != nil {
			return err
		}
		s.log.Warn(logMsg,
			slog.String("crawl_id", u.CrawlID.String()),
			slog.String("url", u.NormalizedURL),
			slog.Int("retry_count", u.RetryCount))
	}
	return nil
}

func (s *Scheduler) ageWorkers(ctx context.Context) error {
	if _, err := s.store.MarkStaleWorkers(ctx, workerStaleAfter); err != nil {
		return err
	}
	alive, err := s.store.CountAliveWorkers(ctx, workerStaleAfter)
	if err != nil {
		return err
	}
	metrics.ActiveWorkers.Set(float64(alive))

	workers, err := s.store.ListWorkers(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, w := range workers {
		metrics.WorkerHeartbeatAge.WithLabelValues(w.ID).Set(now.Sub(w.LastHeartbeat).Seconds())
	}
	return nil
}
