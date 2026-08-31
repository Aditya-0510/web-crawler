// Command search serves full-text queries against the OpenSearch index.
package main

import (
	"errors"
	"log/slog"
	"net/http"
	"sync"

	"github.com/saditya/distributed-crawler/internal/bootstrap"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/search"
	"github.com/saditya/distributed-crawler/internal/searchindex"
)

func main() {
	cfg, log, err := bootstrap.Init("search")
	if err != nil {
		bootstrap.Fatal(nil, "configuration error", err)
	}

	ctx, stop := bootstrap.SignalContext()
	defer stop()

	client, err := searchindex.New(cfg.OpenSearch, log)
	if err != nil {
		bootstrap.Fatal(log, "opensearch configuration failed", err)
	}
	if err := client.WaitForCluster(ctx); err != nil {
		bootstrap.Fatal(log, "opensearch never became ready", err)
	}
	// Creating the index here too means search works even if it is started
	// before the indexer has seen its first page.
	if err := client.EnsureIndex(ctx); err != nil {
		bootstrap.Fatal(log, "could not create opensearch index", err)
	}

	svc := search.New(cfg, client, log)
	srv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           svc.Routes(),
		ReadHeaderTimeout: cfg.Server.ReadTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if err := httpx.Serve(ctx, srv, cfg.Server.ShutdownTimeout, log); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("search server stopped", slog.String("error", err.Error()))
		}
	}()
	go func() {
		defer wg.Done()
		if err := httpx.ServeMetrics(ctx, cfg.Server.MetricsAddr, log); err != nil {
			log.Error("metrics server stopped", slog.String("error", err.Error()))
		}
	}()

	log.Info("search service ready", slog.String("addr", cfg.Server.Addr), slog.String("index", client.Index()))
	wg.Wait()
	log.Info("search service shut down cleanly")
}
