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
	// Re-delivery of a start command must not restart a finished crawl.
	if crawl.Status != models.CrawlQueued {
		log.Info("crawl already started", slog.String("status", string(crawl.Status)))
		return nil
	}

	moved, err := s.store.TransitionCrawl(ctx, job.CrawlID,
		[]models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
	if err != nil {
		return err
	}
	if !moved {
		log.Info("crawl start lost the race, another scheduler owns it")
		return nil
	}

	crawlID := job.CrawlID.String()
	var (
		keys     []string
		payloads []any
		claimed  []string
	)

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
		if result != cache.ClaimGranted {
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
			_ = s.cache.ReleaseURL(ctx, crawlID, parsed.Normalized)
			return err
		}
		claimed = append(claimed, parsed.Normalized)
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
		_, err := s.store.TransitionCrawl(ctx, job.CrawlID,
			[]models.CrawlStatus{models.CrawlRunning}, models.CrawlFailed, "no valid seed urls")
		metrics.CrawlsCompletedTotal.WithLabelValues(string(models.CrawlFailed)).Inc()
		return err
	}

	if _, err := s.cache.AddInFlight(ctx, crawlID, int64(len(payloads))); err != nil {
		return err
	}
	if err := s.producer.PublishBatch(ctx, s.cfg.Kafka.CrawlURLsTopic, keys, payloads); err != nil {
		_, _ = s.cache.AddInFlight(ctx, crawlID, -int64(len(payloads)))
		for _, u := range claimed {
			_ = s.cache.ReleaseURL(ctx, crawlID, u)
		}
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

	// Counters are derived from PostgreSQL rather than accumulated from these
	// messages, so duplicate delivery cannot inflate them.
	if err := s.store.RecomputeCrawlCounters(ctx, result.CrawlID); err != nil {
		return err
	}
	return s.evaluateCompletion(ctx, result.CrawlID)
}

// evaluateCompletion finishes a crawl once no work is in flight and no URL is
// pending. Both conditions are required: the in-flight counter closes the
// window where children have been published but not yet persisted.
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

	inFlight, err := s.cache.InFlight(ctx, crawlID.String())
	if err != nil {
		return err
	}
	if inFlight > 0 {
		return nil
	}

	counts, err := s.store.CountURLsByStatus(ctx, crawlID)
	if err != nil {
		return err
	}
	if counts[models.URLPending] > 0 || counts[models.URLCrawling] > 0 {
		return nil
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
// The in-flight counter is intentionally left alone: the job never finished, so
// its slot is still legitimately reserved.
func (s *Scheduler) reclaimStaleJobs(ctx context.Context) error {
	stale, err := s.store.ReclaimStaleURLs(ctx, staleJobTimeout, staleReclaimLimit)
	if err != nil {
		return err
	}
	if len(stale) == 0 {
		return nil
	}

	for _, u := range stale {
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
		s.log.Warn("reclaimed abandoned crawl job",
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
