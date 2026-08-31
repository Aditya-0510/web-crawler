// Package search exposes the read-only search API backed by OpenSearch.
package search

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/searchindex"
)

// Service serves search queries.
type Service struct {
	cfg    *config.Config
	client *searchindex.Client
	log    *slog.Logger
}

// New builds the search service.
func New(cfg *config.Config, client *searchindex.Client, log *slog.Logger) *Service {
	return &Service{cfg: cfg, client: client, log: log}
}

// Routes returns the service's HTTP handler.
func (s *Service) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/search", s.handleSearch)
	mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	mux.HandleFunc("GET /healthz", s.handleHealth)

	return httpx.Chain(mux,
		httpx.Recoverer(s.log),
		httpx.RequestLogger(s.log),
		httpx.CORS(),
	)
}

func (s *Service) handleSearch(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if len(query) > 512 {
		metrics.SearchRequestsTotal.WithLabelValues("invalid").Inc()
		httpx.WriteError(w, http.StatusBadRequest, "query too long", "q must be at most 512 characters")
		return
	}

	page := httpx.QueryInt(r, "page", 1, 1, 1000)
	pageSize := httpx.QueryInt(r, "page_size", s.cfg.Search.DefaultPageSize, 1, s.cfg.Search.MaxPageSize)

	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.Search.QueryTimeout)
	defer cancel()

	resp, err := s.client.Search(ctx, searchindex.Query{
		Text:    query,
		Domain:  strings.TrimSpace(r.URL.Query().Get("domain")),
		CrawlID: strings.TrimSpace(r.URL.Query().Get("crawl_id")),
		From:    (page - 1) * pageSize,
		Size:    pageSize,
	})
	metrics.SearchLatencySeconds.Observe(time.Since(start).Seconds())

	if err != nil {
		s.log.Error("search failed", slog.String("query", query), slog.String("error", err.Error()))
		metrics.SearchErrorsTotal.WithLabelValues("backend").Inc()
		metrics.SearchRequestsTotal.WithLabelValues("error").Inc()
		httpx.WriteError(w, http.StatusBadGateway, "search backend unavailable")
		return
	}

	resp.Page = page
	resp.PageSize = pageSize
	metrics.SearchRequestsTotal.WithLabelValues("ok").Inc()
	httpx.WriteJSON(w, http.StatusOK, resp)
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := s.client.Ping(ctx); err != nil {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":     "degraded",
			"opensearch": err.Error(),
		})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"status":     "ok",
		"service":    "search",
		"opensearch": "ok",
		"index":      s.client.Index(),
	})
}
