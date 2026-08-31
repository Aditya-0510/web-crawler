// Command scheduler owns the crawl lifecycle: it seeds Kafka from crawl
// requests, keeps crawl statistics current, completes drained crawls and
// recovers jobs abandoned by dead workers.
package main

import (
	"log/slog"
	"sync"

	"github.com/saditya/distributed-crawler/internal/bootstrap"
	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/scheduler"
	"github.com/saditya/distributed-crawler/internal/store"
)

func main() {
	cfg, log, err := bootstrap.Init("scheduler")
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

	svc := scheduler.New(cfg, db, redis, producer, log)
	defer svc.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := svc.Run(ctx); err != nil {
			log.Error("scheduler stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := httpx.ServeMetrics(ctx, cfg.Server.MetricsAddr, log); err != nil {
			log.Error("metrics server stopped", slog.String("error", err.Error()))
		}
	}()

	wg.Wait()
	log.Info("scheduler shut down cleanly")
}
