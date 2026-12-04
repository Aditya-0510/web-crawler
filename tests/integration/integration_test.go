//go:build integration

// Package integration exercises each component against the real infrastructure
// started by docker compose. Nothing here is mocked: these tests verify the
// contracts with PostgreSQL, Redis, Kafka and OpenSearch.
//
//	make docker-up && make test-integration
package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/models"
	"github.com/saditya/distributed-crawler/internal/ratelimit"
	"github.com/saditya/distributed-crawler/internal/searchindex"
	"github.com/saditya/distributed-crawler/internal/store"
)

// infraUnavailable skips the test when a dependency is not running, which
// keeps `go test` usable without the stack. CI sets INTEGRATION_REQUIRE_INFRA
// so that a broken stack fails the build instead of silently skipping it.
func infraUnavailable(t *testing.T, name string, err error) {
	t.Helper()
	if os.Getenv("INTEGRATION_REQUIRE_INFRA") != "" {
		t.Fatalf("%s unavailable: %v", name, err)
	}
	t.Skipf("%s unavailable: %v", name, err)
}

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// testConfig points at the infrastructure exposed by docker compose on
// localhost. Override with the usual environment variables when needed.
func testConfig(t *testing.T) *config.Config {
	t.Helper()

	setDefault := func(key, value string) {
		if os.Getenv(key) == "" {
			t.Setenv(key, value)
		}
	}
	setDefault("POSTGRES_URL", "postgres://crawler:crawler@localhost:5432/crawler?sslmode=disable")
	setDefault("REDIS_URL", "redis://localhost:6379/1")
	setDefault("KAFKA_BROKERS", "localhost:29092")
	setDefault("OPENSEARCH_URL", "http://localhost:9200")

	cfg, err := config.Load("integration-test")
	require.NoError(t, err)
	return cfg
}

func newStore(t *testing.T, cfg *config.Config) *store.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db, err := store.New(ctx, cfg.Postgres)
	require.NoError(t, err)
	if err := db.Ping(ctx); err != nil {
		db.Close()
		infraUnavailable(t, "postgres", err)
	}
	require.NoError(t, store.Migrate(ctx, db, testLogger()))
	t.Cleanup(db.Close)
	return db
}

func newCache(t *testing.T, cfg *config.Config) *cache.Client {
	t.Helper()
	c, err := cache.New(cfg.Redis)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Ping(ctx); err != nil {
		_ = c.Close()
		infraUnavailable(t, "redis", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func seedCrawl(t *testing.T, db *store.Store, maxPages int) *models.Crawl {
	t.Helper()
	crawl := &models.Crawl{
		ID:             uuid.New(),
		Status:         models.CrawlQueued,
		SeedURLs:       []string{"https://example.com/"},
		AllowedDomains: []string{"example.com"},
		MaxDepth:       2,
		MaxPages:       maxPages,
	}
	require.NoError(t, db.CreateCrawl(context.Background(), crawl))
	return crawl
}

// ---------------------------------------------------------------------------
// Worker -> PostgreSQL
// ---------------------------------------------------------------------------

func TestPostgresCrawlLifecycle(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	crawl := seedCrawl(t, db, 100)

	loaded, err := db.GetCrawl(ctx, crawl.ID)
	require.NoError(t, err)
	assert.Equal(t, models.CrawlQueued, loaded.Status)

	moved, err := db.TransitionCrawl(ctx, crawl.ID, []models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
	require.NoError(t, err)
	assert.True(t, moved)

	// Replaying the same transition must be a no-op, not an error.
	again, err := db.TransitionCrawl(ctx, crawl.ID, []models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
	require.NoError(t, err)
	assert.False(t, again, "a redelivered start command must not restart the crawl")

	running, err := db.GetCrawl(ctx, crawl.ID)
	require.NoError(t, err)
	assert.Equal(t, models.CrawlRunning, running.Status)
	assert.NotNil(t, running.StartedAt)
}

func TestPostgresURLUpsertIsIdempotent(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()
	crawl := seedCrawl(t, db, 100)

	u := &models.URL{
		CrawlID:       crawl.ID,
		URL:           "https://example.com/about",
		NormalizedURL: "https://example.com/about",
		Domain:        "example.com",
		Status:        models.URLPending,
		Depth:         1,
	}

	firstID, inserted, err := db.UpsertURL(ctx, u)
	require.NoError(t, err)
	assert.True(t, inserted)

	secondID, insertedAgain, err := db.UpsertURL(ctx, u)
	require.NoError(t, err)
	assert.Equal(t, firstID, secondID, "the unique constraint collapses duplicates")
	assert.False(t, insertedAgain, "duplicate Kafka delivery must not count as a new discovery")

	counts, err := db.CountURLsByStatus(ctx, crawl.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, counts[models.URLPending])
}

func TestPostgresPageUpsertDetectsContentChange(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()
	crawl := seedCrawl(t, db, 100)

	urlID, _, err := db.UpsertURL(ctx, &models.URL{
		CrawlID: crawl.ID, URL: "https://example.com/p", NormalizedURL: "https://example.com/p",
		Domain: "example.com", Status: models.URLPending,
	})
	require.NoError(t, err)

	page := &models.Page{
		URLID: urlID, CrawlID: crawl.ID, URL: "https://example.com/p",
		NormalizedURL: "https://example.com/p", Domain: "example.com",
		Title: "Hello", Headings: []string{"Hello"}, TextContent: "body",
		WordCount: 1, HTTPStatus: 200, ContentType: "text/html", ContentHash: "hash-1",
	}

	pageID, changed, err := db.UpsertPage(ctx, page)
	require.NoError(t, err)
	assert.True(t, changed, "the first version of a page is always a change")

	_, changed, err = db.UpsertPage(ctx, page)
	require.NoError(t, err)
	assert.False(t, changed, "re-crawling identical content must not trigger re-indexing")

	page.ContentHash = "hash-2"
	_, changed, err = db.UpsertPage(ctx, page)
	require.NoError(t, err)
	assert.True(t, changed)

	newly, err := db.MarkPageIndexed(ctx, pageID, "hash-2")
	require.NoError(t, err)
	assert.True(t, newly)

	newly, err = db.MarkPageIndexed(ctx, pageID, "hash-2")
	require.NoError(t, err)
	assert.False(t, newly, "counters must not move on duplicate indexing")
}

func TestPostgresReclaimsAbandonedJobs(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	crawl := seedCrawl(t, db, 100)
	_, err := db.TransitionCrawl(ctx, crawl.ID, []models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
	require.NoError(t, err)

	urlID, _, err := db.UpsertURL(ctx, &models.URL{
		CrawlID: crawl.ID, URL: "https://example.com/stuck", NormalizedURL: "https://example.com/stuck",
		Domain: "example.com", Status: models.URLPending, Depth: 1,
	})
	require.NoError(t, err)

	// Simulate a worker that claimed the job and then died.
	claimed, err := db.ClaimURLForCrawl(ctx, urlID, "dead-worker")
	require.NoError(t, err)
	require.True(t, claimed)
	time.Sleep(1100 * time.Millisecond)

	reclaimed, err := db.ReclaimStaleURLs(ctx, time.Second, 10)
	require.NoError(t, err)

	var found bool
	for _, r := range reclaimed {
		if r.ID == urlID {
			found = true
			assert.Equal(t, models.URLPending, r.Status)
			assert.Equal(t, 2, r.MaxDepth, "crawl limits travel with the reclaimed job")
		}
	}
	assert.True(t, found, "an abandoned job must become available again")
}

func TestPostgresClaimRejectsDuplicateDelivery(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	crawl := seedCrawl(t, db, 100)
	urlID, _, err := db.UpsertURL(ctx, &models.URL{
		CrawlID: crawl.ID, URL: "https://example.com/dup", NormalizedURL: "https://example.com/dup",
		Domain: "example.com", Status: models.URLPending,
	})
	require.NoError(t, err)

	claimed, err := db.ClaimURLForCrawl(ctx, urlID, "worker-a")
	require.NoError(t, err)
	assert.True(t, claimed, "the first delivery claims a pending url")

	claimed, err = db.ClaimURLForCrawl(ctx, urlID, "worker-b")
	require.NoError(t, err)
	assert.False(t, claimed, "a duplicate delivery to another worker must be dropped")

	claimed, err = db.ClaimURLForCrawl(ctx, urlID, "worker-a")
	require.NoError(t, err)
	assert.True(t, claimed, "a handler retry on the owning worker may continue")

	require.NoError(t, db.MarkURLCrawled(ctx, urlID, 200, "text/html"))
	claimed, err = db.ClaimURLForCrawl(ctx, urlID, "worker-a")
	require.NoError(t, err)
	assert.False(t, claimed, "a finished url is never crawled again")
}

func TestPostgresCompletionSeesActiveURLs(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	crawl := seedCrawl(t, db, 100)
	active, err := db.HasActiveURLs(ctx, crawl.ID)
	require.NoError(t, err)
	assert.False(t, active)

	urlID, _, err := db.UpsertURL(ctx, &models.URL{
		CrawlID: crawl.ID, URL: "https://example.com/a", NormalizedURL: "https://example.com/a",
		Domain: "example.com", Status: models.URLPending,
	})
	require.NoError(t, err)
	active, err = db.HasActiveURLs(ctx, crawl.ID)
	require.NoError(t, err)
	assert.True(t, active, "a pending url keeps the crawl open")

	require.NoError(t, db.MarkURLSkippedByKey(ctx, crawl.ID, "https://example.com/a", "beyond max depth"))
	active, err = db.HasActiveURLs(ctx, crawl.ID)
	require.NoError(t, err)
	assert.False(t, active, "a skipped url no longer holds the crawl open")

	// Skipping by key must never overwrite a real outcome.
	require.NoError(t, db.MarkURLCrawled(ctx, urlID, 200, "text/html"))
	require.NoError(t, db.MarkURLSkippedByKey(ctx, crawl.ID, "https://example.com/a", "late duplicate"))
	counts, err := db.CountURLsByStatus(ctx, crawl.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, counts[models.URLCrawled])
}

// A Kafka message can be lost after its row was written as 'pending' (for
// example when a consumer gives up during an outage). Without recovery the
// crawl would stay 'running' forever.
func TestPostgresReclaimsOrphanedPendingURLsOfStalledCrawl(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	crawl := seedCrawl(t, db, 100)
	_, err := db.TransitionCrawl(ctx, crawl.ID, []models.CrawlStatus{models.CrawlQueued}, models.CrawlRunning, "")
	require.NoError(t, err)

	urlID, _, err := db.UpsertURL(ctx, &models.URL{
		CrawlID: crawl.ID, URL: "https://example.com/orphan", NormalizedURL: "https://example.com/orphan",
		Domain: "example.com", Status: models.URLPending, Depth: 1,
	})
	require.NoError(t, err)

	reclaimed, err := db.ReclaimStalledURLs(ctx, time.Minute, 1000)
	require.NoError(t, err)
	for _, r := range reclaimed {
		assert.NotEqual(t, urlID, r.ID, "a crawl that is still making progress must be left alone")
	}

	time.Sleep(1100 * time.Millisecond)
	reclaimed, err = db.ReclaimStalledURLs(ctx, time.Second, 1000)
	require.NoError(t, err)

	var found bool
	for _, r := range reclaimed {
		if r.ID == urlID {
			found = true
			assert.Equal(t, models.URLPending, r.Status)
			assert.Equal(t, 2, r.MaxDepth, "crawl limits travel with the republished job")
		}
	}
	assert.True(t, found, "an orphaned pending url of a stalled crawl must be republished")

	reclaimed, err = db.ReclaimStalledURLs(ctx, time.Second, 1000)
	require.NoError(t, err)
	for _, r := range reclaimed {
		assert.NotEqual(t, urlID, r.ID, "a just-republished url is not republished again immediately")
	}
}

func TestPostgresWorkerHeartbeats(t *testing.T) {
	cfg := testConfig(t)
	db := newStore(t, cfg)
	ctx := context.Background()

	id := "worker-" + uuid.NewString()
	w := &models.Worker{ID: id, Status: models.WorkerAlive, Hostname: "test", StartedAt: time.Now().UTC()}
	require.NoError(t, db.Heartbeat(ctx, w))

	w.ProcessedJobs = 12
	require.NoError(t, db.Heartbeat(ctx, w))

	workers, err := db.ListWorkers(ctx)
	require.NoError(t, err)

	var got *models.Worker
	for _, candidate := range workers {
		if candidate.ID == id {
			got = candidate
		}
	}
	require.NotNil(t, got)
	assert.Equal(t, int64(12), got.ProcessedJobs)

	alive, err := db.CountAliveWorkers(ctx, time.Minute)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, alive, 1)
}

// ---------------------------------------------------------------------------
// Worker -> Redis
// ---------------------------------------------------------------------------

func TestRedisDeduplicationIsAtomicAcrossWorkers(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	crawlID := uuid.NewString()
	url := "https://example.com/contested"

	const workers = 25
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		granted int
	)
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			result, err := redis.ClaimURL(ctx, crawlID, url, 1000)
			if err == nil && result == cache.ClaimGranted {
				mu.Lock()
				granted++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	assert.Equal(t, 1, granted, "exactly one worker may win the claim for a URL")
}

func TestRedisEnforcesPageBudget(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	crawlID := uuid.NewString()
	const budget = 5

	granted := 0
	exhausted := 0
	for i := 0; i < budget*3; i++ {
		result, err := redis.ClaimURL(ctx, crawlID, fmt.Sprintf("https://example.com/p/%d", i), budget)
		require.NoError(t, err)
		switch result {
		case cache.ClaimGranted:
			granted++
		case cache.ClaimBudgetExhausted:
			exhausted++
		}
	}

	assert.Equal(t, budget, granted, "max_pages must be enforced globally")
	assert.Positive(t, exhausted)

	used, err := redis.PagesReserved(ctx, crawlID)
	require.NoError(t, err)
	assert.Equal(t, int64(budget), used)
}

func TestRedisReleaseReturnsBudget(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	crawlID := uuid.NewString()
	url := "https://example.com/rollback"

	result, err := redis.ClaimURL(ctx, crawlID, url, 10)
	require.NoError(t, err)
	require.Equal(t, cache.ClaimGranted, result)

	require.NoError(t, redis.ReleaseURL(ctx, crawlID, url))

	used, err := redis.PagesReserved(ctx, crawlID)
	require.NoError(t, err)
	assert.Equal(t, int64(0), used, "a rolled-back publish must return its budget slot")

	result, err = redis.ClaimURL(ctx, crawlID, url, 10)
	require.NoError(t, err)
	assert.Equal(t, cache.ClaimGranted, result, "the URL is claimable again after release")
}

func TestRedisCancellationFlag(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	crawlID := uuid.NewString()
	cancelled, err := redis.IsCancelled(ctx, crawlID)
	require.NoError(t, err)
	assert.False(t, cancelled)

	require.NoError(t, redis.MarkCancelled(ctx, crawlID))
	cancelled, err = redis.IsCancelled(ctx, crawlID)
	require.NoError(t, err)
	assert.True(t, cancelled)
}

func TestRateLimitIsSharedAcrossWorkers(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	domain := "ratelimit-" + uuid.NewString() + ".test"

	// Two limiter instances stand in for two separate worker processes.
	workerA := ratelimit.New(redis.Redis(), 2, 5)
	workerB := ratelimit.New(redis.Redis(), 2, 5)

	allowed := 0
	for i := 0; i < 20; i++ {
		limiter := workerA
		if i%2 == 1 {
			limiter = workerB
		}
		ok, _, err := limiter.AllowRate(ctx, domain, 2, 5)
		require.NoError(t, err)
		if ok {
			allowed++
		}
	}

	assert.LessOrEqual(t, allowed, 6,
		"the burst is shared: two workers must not each get their own budget")
	assert.GreaterOrEqual(t, allowed, 5)
}

func TestRateLimitRefillsOverTime(t *testing.T) {
	cfg := testConfig(t)
	redis := newCache(t, cfg)
	ctx := context.Background()

	domain := "refill-" + uuid.NewString() + ".test"
	limiter := ratelimit.New(redis.Redis(), 10, 1)

	ok, _, err := limiter.Allow(ctx, domain)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, retryAfter, err := limiter.Allow(ctx, domain)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Positive(t, retryAfter)

	acquired, err := limiter.Wait(ctx, domain, 10, 1, time.Second)
	require.NoError(t, err)
	assert.True(t, acquired, "tokens refill at the configured rate")
}

// ---------------------------------------------------------------------------
// Kafka
// ---------------------------------------------------------------------------

func TestKafkaProducerConsumerRoundTrip(t *testing.T) {
	cfg := testConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	if err := messaging.WaitForBrokers(ctx, cfg.Kafka.Brokers, testLogger()); err != nil {
		infraUnavailable(t, "kafka", err)
	}

	topic := "integration-test-" + uuid.NewString()
	require.NoError(t, messaging.EnsureTopics(ctx, cfg.Kafka.Brokers,
		[]messaging.TopicSpec{{Name: topic, Partitions: 3, Replicas: 1}}))

	producer := messaging.NewProducer(cfg.Kafka.Brokers)
	defer producer.Close()

	crawlID := uuid.New()
	const messageCount = 5
	for i := 0; i < messageCount; i++ {
		msg := models.CrawlURLMessage{
			CrawlID:       crawlID,
			URL:           fmt.Sprintf("https://example.com/page-%d", i),
			NormalizedURL: fmt.Sprintf("https://example.com/page-%d", i),
			Domain:        "example.com",
			Depth:         1,
			CreatedAt:     time.Now().UTC(),
		}
		require.NoError(t, producer.Publish(ctx, topic, msg.NormalizedURL, msg))
	}

	// Two readers in one group: work is split, not duplicated.
	consumer := messaging.NewConsumer(messaging.ConsumerConfig{
		Brokers:     cfg.Kafka.Brokers,
		Topic:       topic,
		GroupID:     "integration-group-" + uuid.NewString(),
		Concurrency: 2,
		Logger:      testLogger(),
	})
	defer consumer.Close()

	consumeCtx, stopConsume := context.WithCancel(ctx)
	var (
		mu       sync.Mutex
		received []string
	)
	done := make(chan struct{})

	go func() {
		defer close(done)
		_ = consumer.Run(consumeCtx, func(_ context.Context, m kafkago.Message) error {
			mu.Lock()
			received = append(received, string(m.Key))
			count := len(received)
			mu.Unlock()
			if count >= messageCount {
				stopConsume()
			}
			return nil
		})
	}()

	select {
	case <-done:
	case <-ctx.Done():
		stopConsume()
		t.Fatal("timed out waiting for kafka messages")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, received, messageCount)
}

// ---------------------------------------------------------------------------
// Indexer -> OpenSearch
// ---------------------------------------------------------------------------

func TestOpenSearchIndexAndSearch(t *testing.T) {
	cfg := testConfig(t)
	cfg.OpenSearch.Index = "integration-test-pages"

	client, err := searchindex.New(cfg.OpenSearch, testLogger())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := client.Ping(ctx); err != nil {
		infraUnavailable(t, "opensearch", err)
	}
	require.NoError(t, client.EnsureIndex(ctx))

	crawlID := uuid.NewString()
	docs := []searchindex.Document{
		{
			URL: "https://example.com/distributed", Domain: "example.com", CrawlID: crawlID,
			Title: "Introduction to Distributed Systems", Description: "Consensus and replication",
			Headings: []string{"Consensus"}, Content: "Distributed systems coordinate many machines to act as one.",
			HTTPStatus: 200, ContentHash: "h1", CrawledAt: time.Now().UTC(), IndexedAt: time.Now().UTC(),
		},
		{
			URL: "https://other.org/cooking", Domain: "other.org", CrawlID: crawlID,
			Title: "Sourdough Baking", Content: "Flour, water, salt and patience.",
			HTTPStatus: 200, ContentHash: "h2", CrawledAt: time.Now().UTC(), IndexedAt: time.Now().UTC(),
		},
	}

	failed, err := client.BulkIndex(ctx, docs)
	require.NoError(t, err)
	require.Zero(t, failed)
	require.NoError(t, client.Refresh(ctx))

	res, err := client.Search(ctx, searchindex.Query{Text: "distributed systems", Size: 10})
	require.NoError(t, err)
	require.NotEmpty(t, res.Results)
	assert.Equal(t, "https://example.com/distributed", res.Results[0].URL,
		"OpenSearch relevance must rank the matching document first")
	assert.Positive(t, res.Results[0].Score)

	filtered, err := client.Search(ctx, searchindex.Query{Text: "distributed", Domain: "other.org", Size: 10})
	require.NoError(t, err)
	assert.Empty(t, filtered.Results, "the domain filter must exclude non-matching hosts")

	// Re-indexing the same URL must overwrite, never duplicate.
	_, err = client.BulkIndex(ctx, docs[:1])
	require.NoError(t, err)
	require.NoError(t, client.Refresh(ctx))

	again, err := client.Search(ctx, searchindex.Query{Text: "distributed systems", Size: 10})
	require.NoError(t, err)
	assert.Equal(t, res.Total, again.Total, "deterministic document ids make indexing idempotent")
}
