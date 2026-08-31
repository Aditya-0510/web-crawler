// Command api serves the public REST API and the search UI.
package main

import (
	"errors"
	"log/slog"
	"net/http"
	"sync"

	"github.com/saditya/distributed-crawler/internal/api"
	"github.com/saditya/distributed-crawler/internal/bootstrap"
	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/promapi"
	"github.com/saditya/distributed-crawler/internal/store"
)

func main() {
	cfg, log, err := bootstrap.Init("api")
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
	// The API owns schema migrations; an advisory lock keeps concurrent
	// replicas from racing.
	if err := store.Migrate(ctx, db, log); err != nil {
		bootstrap.Fatal(log, "migrations failed", err)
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

	server := api.New(cfg, db, redis, producer, promapi.New(cfg.Prometheus), log)
	srv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           server.Routes(),
		ReadHeaderTimeout: cfg.Server.ReadTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := httpx.Serve(ctx, srv, cfg.Server.ShutdownTimeout, log); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("api server stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := httpx.ServeMetrics(ctx, cfg.Server.MetricsAddr, log); err != nil {
			log.Error("metrics server stopped", slog.String("error", err.Error()))
		}
	}()

	log.Info("api ready", slog.String("addr", cfg.Server.Addr))
	wg.Wait()
	log.Info("api shut down cleanly")
}
