// Command indexer consumes crawled pages from Kafka and writes them to
// OpenSearch.
package main

import (
	"log/slog"
	"sync"

	"github.com/saditya/distributed-crawler/internal/bootstrap"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/indexer"
	"github.com/saditya/distributed-crawler/internal/searchindex"
	"github.com/saditya/distributed-crawler/internal/store"
)

func main() {
	cfg, log, err := bootstrap.Init("indexer")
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

	search, err := searchindex.New(cfg.OpenSearch, log)
	if err != nil {
		bootstrap.Fatal(log, "opensearch configuration failed", err)
	}
	if err := search.WaitForCluster(ctx); err != nil {
		bootstrap.Fatal(log, "opensearch never became ready", err)
	}
	// The indexer owns the index definition, including analyzers and mappings.
	if err := search.EnsureIndex(ctx); err != nil {
		bootstrap.Fatal(log, "could not create opensearch index", err)
	}

	if err := bootstrap.EnsureKafka(ctx, cfg, log); err != nil {
		bootstrap.Fatal(log, "kafka bootstrap failed", err)
	}

	svc := indexer.New(cfg, db, search, log)
	defer svc.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := svc.Run(ctx); err != nil {
			log.Error("indexer stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := httpx.ServeMetrics(ctx, cfg.Server.MetricsAddr, log); err != nil {
			log.Error("metrics server stopped", slog.String("error", err.Error()))
		}
	}()

	wg.Wait()
	log.Info("indexer shut down cleanly")
}
