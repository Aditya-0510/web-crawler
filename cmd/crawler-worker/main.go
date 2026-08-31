// Command crawler-worker consumes URLs from Kafka, fetches and extracts pages,
// and publishes discovered links and indexing work. Run as many replicas as
// the crawl budget allows: they share one Kafka consumer group.
package main

import (
	"log/slog"
	"sync"

	"github.com/saditya/distributed-crawler/internal/bootstrap"
	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/crawler"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/ratelimit"
	"github.com/saditya/distributed-crawler/internal/robots"
	"github.com/saditya/distributed-crawler/internal/store"
)

func main() {
	cfg, log, err := bootstrap.Init("crawler-worker")
	if err != nil {
		bootstrap.Fatal(nil, "configuration error", err)
	}

	ctx, stop := bootstrap.SignalContext()
	defer stop()

	db, err := store.New(ctx, cfg.Postgres)
	if err != nil {
		bootstrap.Fatal(log, "postgres connection failed", err)
	}
	defer db.Close()
	if err := store.WaitForPostgres(ctx, db, log); err != nil {
		bootstrap.Fatal(log, "postgres never became ready", err)
	}

	redis, err := cache.New(cfg.Redis)
	if err != nil {
		bootstrap.Fatal(log, "redis configuration failed", err)
	}
	defer redis.Close()
	if err := redis.WaitForRedis(ctx); err != nil {
		bootstrap.Fatal(log, "redis never became ready", err)
	}

	if err := bootstrap.EnsureKafka(ctx, cfg, log); err != nil {
		bootstrap.Fatal(log, "kafka bootstrap failed", err)
	}

	producer := messaging.NewProducer(cfg.Kafka.Brokers)
	defer producer.Close()

	httpClient := crawler.NewHTTPClient(cfg.Crawler)
	worker := crawler.NewWorker(cfg, crawler.Deps{
		Store:    db,
		Cache:    redis,
		Limiter:  ratelimit.New(redis.Redis(), cfg.Crawler.RateLimit, cfg.Crawler.RateBurst),
		Robots:   robots.NewChecker(redis, httpClient, cfg.Crawler.UserAgent, cfg.Redis.RobotsTTL, log),
		Fetcher:  crawler.NewFetcher(httpClient, cfg.Crawler),
		Producer: producer,
		Logger:   log,
	})
	defer worker.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := worker.Run(ctx); err != nil {
			log.Error("worker stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := httpx.ServeMetrics(ctx, cfg.Server.MetricsAddr, log); err != nil {
			log.Error("metrics server stopped", slog.String("error", err.Error()))
		}
	}()

	wg.Wait()
	log.Info("crawler worker shut down cleanly")
}
