// Package api implements the public REST API: crawl submission and inspection,
// job and worker introspection, dashboard statistics, health checks, and a thin
// proxy in front of the search service so clients have a single entry point.
//
// The web UI talks to this package and nothing else.
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/saditya/distributed-crawler/internal/cache"
	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/crawler"
	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/models"
	"github.com/saditya/distributed-crawler/internal/promapi"
	"github.com/saditya/distributed-crawler/internal/store"
)

// Request limits that protect the system from abusive crawl submissions.
const (
	maxSeedURLs       = 20
	maxAllowedDomains = 20
	maxDepthLimit     = 10
	maxPagesLimit     = 100_000
	// workerFreshness is how recent a heartbeat must be for a worker to count
	// as alive in the statistics endpoint.
	workerFreshness = 45 * time.Second
)

// Server is the REST API.
type Server struct {
	cfg      *config.Config
	store    *store.Store
	cache    *cache.Client
	producer *messaging.Producer
	prom     *promapi.Client
	log      *slog.Logger
	search   *http.Client
}

// New builds the API server.
func New(cfg *config.Config, st *store.Store, ch *cache.Client, producer *messaging.Producer, prom *promapi.Client, log *slog.Logger) *Server {
	return &Server{
		cfg:      cfg,
		store:    st,
		cache:    ch,
		producer: producer,
		prom:     prom,
		log:      log,
		search:   &http.Client{Timeout: cfg.Search.QueryTimeout + 2*time.Second},
	}
}

// Routes returns the fully wired HTTP handler.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /api/v1/crawls", s.createCrawl)
	mux.HandleFunc("GET /api/v1/crawls", s.listCrawls)
	mux.HandleFunc("GET /api/v1/crawls/{id}", s.getCrawl)
	mux.HandleFunc("GET /api/v1/crawls/{id}/pages", s.listCrawlPages)
	mux.HandleFunc("POST /api/v1/crawls/{id}/cancel", s.cancelCrawl)
	mux.HandleFunc("GET /api/v1/jobs", s.listJobs)
	mux.HandleFunc("GET /api/v1/search", s.proxySearch)
	mux.HandleFunc("GET /api/v1/workers", s.listWorkers)
	mux.HandleFunc("GET /api/v1/stats", s.getStats)
	mux.HandleFunc("GET /api/v1/domains", s.listDomains)
	mux.HandleFunc("GET /api/v1/metrics/instant", s.instantMetric)
	mux.HandleFunc("GET /api/v1/metrics/range", s.rangeMetric)
	mux.HandleFunc("GET /api/v1/health", s.health)
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /openapi.yaml", s.openAPI)
	mux.HandleFunc("GET /", s.index)

	return httpx.Chain(mux,
		httpx.Recoverer(s.log),
		httpx.RequestLogger(s.log),
		httpx.CORS(),
	)
}

// ---------------------------------------------------------------------------
// Crawls
// ---------------------------------------------------------------------------

// CreateCrawlRequest is the body of POST /api/v1/crawls.
type CreateCrawlRequest struct {
	SeedURLs       []string `json:"seed_urls"`
	MaxDepth       *int     `json:"max_depth,omitempty"`
	MaxPages       *int     `json:"max_pages,omitempty"`
	AllowedDomains []string `json:"allowed_domains,omitempty"`
}

// CreateCrawlResponse is returned when a crawl is accepted.
type CreateCrawlResponse struct {
	CrawlID  string   `json:"crawl_id"`
	Status   string   `json:"status"`
	SeedURLs []string `json:"seed_urls"`
	MaxDepth int      `json:"max_depth"`
	MaxPages int      `json:"max_pages"`
}

func (s *Server) createCrawl(w http.ResponseWriter, r *http.Request) {
	var req CreateCrawlRequest
	if err := httpx.DecodeJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if len(req.SeedURLs) == 0 {
		httpx.WriteError(w, http.StatusBadRequest, "seed_urls is required")
		return
	}
	if len(req.SeedURLs) > maxSeedURLs {
		httpx.WriteError(w, http.StatusBadRequest,
			fmt.Sprintf("at most %d seed urls are allowed", maxSeedURLs))
		return
	}
	if len(req.AllowedDomains) > maxAllowedDomains {
		httpx.WriteError(w, http.StatusBadRequest,
			fmt.Sprintf("at most %d allowed domains are supported", maxAllowedDomains))
		return
	}

	seeds := make([]string, 0, len(req.SeedURLs))
	seen := make(map[string]bool)
	for _, raw := range req.SeedURLs {
		parsed, err := crawler.ParseSeed(raw, s.cfg.Crawler.AllowPrivateHosts)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest,
				fmt.Sprintf("invalid seed url %q", raw), err.Error())
			return
		}
		if seen[parsed.Normalized] {
			continue
		}
		seen[parsed.Normalized] = true
		seeds = append(seeds, parsed.Normalized)
	}

	maxDepth := s.cfg.Crawler.MaxDepth
	if req.MaxDepth != nil {
		maxDepth = *req.MaxDepth
	}
	if maxDepth < 0 || maxDepth > maxDepthLimit {
		httpx.WriteError(w, http.StatusBadRequest,
			fmt.Sprintf("max_depth must be between 0 and %d", maxDepthLimit))
		return
	}

	maxPages := s.cfg.Crawler.MaxPages
	if req.MaxPages != nil {
		maxPages = *req.MaxPages
	}
	if maxPages < 1 || maxPages > maxPagesLimit {
		httpx.WriteError(w, http.StatusBadRequest,
			fmt.Sprintf("max_pages must be between 1 and %d", maxPagesLimit))
		return
	}

	domains := make([]string, 0, len(req.AllowedDomains))
	for _, d := range req.AllowedDomains {
		if d = strings.ToLower(strings.TrimSpace(d)); d != "" {
			domains = append(domains, d)
		}
	}

	crawl := &models.Crawl{
		ID:             uuid.New(),
		Status:         models.CrawlQueued,
		SeedURLs:       seeds,
		AllowedDomains: domains,
		MaxDepth:       maxDepth,
		MaxPages:       maxPages,
	}
	if err := s.store.CreateCrawl(r.Context(), crawl); err != nil {
		s.log.Error("create crawl failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not create crawl")
		return
	}

	// The scheduler owns the lifecycle; the API only records the request and
	// hands it over through Kafka.
	if err := s.producer.Publish(r.Context(), s.cfg.Kafka.CrawlJobsTopic, crawl.ID.String(), models.CrawlJobMessage{
		Command:        models.JobStart,
		CrawlID:        crawl.ID,
		SeedURLs:       seeds,
		AllowedDomains: domains,
		MaxDepth:       maxDepth,
		MaxPages:       maxPages,
		CreatedAt:      time.Now().UTC(),
	}); err != nil {
		s.log.Error("publish crawl job failed", slog.String("error", err.Error()))
		_, _ = s.store.TransitionCrawl(r.Context(), crawl.ID,
			[]models.CrawlStatus{models.CrawlQueued}, models.CrawlFailed, "could not enqueue crawl job")
		httpx.WriteError(w, http.StatusServiceUnavailable, "could not enqueue crawl job")
		return
	}

	metrics.CrawlsCreatedTotal.Inc()
	s.log.Info("crawl accepted",
		slog.String("crawl_id", crawl.ID.String()),
		slog.Int("seed_urls", len(seeds)),
		slog.Int("max_depth", maxDepth),
		slog.Int("max_pages", maxPages))

	httpx.WriteJSON(w, http.StatusAccepted, CreateCrawlResponse{
		CrawlID:  crawl.ID.String(),
		Status:   string(models.CrawlQueued),
		SeedURLs: seeds,
		MaxDepth: maxDepth,
		MaxPages: maxPages,
	})
}

// CrawlStatusResponse is the detailed view of a crawl.
type CrawlStatusResponse struct {
	*models.Crawl
	PagesPending    int `json:"pages_pending"`
	PagesCrawling   int `json:"pages_crawling"`
	PagesSkipped    int `json:"pages_skipped"`
	PagesDeadLetter int `json:"pages_dead_letter"`
	ActiveWorkers   int `json:"active_workers"`
}

func (s *Server) getCrawl(w http.ResponseWriter, r *http.Request) {
	id, ok := s.crawlID(w, r)
	if !ok {
		return
	}

	crawl, err := s.store.GetCrawl(r.Context(), id)
	if err != nil {
		s.writeStoreError(w, err, "crawl")
		return
	}

	counts, err := s.store.CountURLsByStatus(r.Context(), id)
	if err != nil {
		s.log.Error("count urls failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not load crawl statistics")
		return
	}

	activeWorkers, err := s.store.CountActiveWorkersForCrawl(r.Context(), id)
	if err != nil {
		s.log.Warn("count active workers failed", slog.String("error", err.Error()))
	}

	// Report live counts so progress is visible between scheduler reconciles.
	crawl.PagesDiscovered = 0
	for _, n := range counts {
		crawl.PagesDiscovered += n
	}
	crawl.PagesCrawled = counts[models.URLCrawled]
	crawl.PagesFailed = counts[models.URLFailed] + counts[models.URLDeadLetter]

	httpx.WriteJSON(w, http.StatusOK, CrawlStatusResponse{
		Crawl:           crawl,
		PagesPending:    counts[models.URLPending],
		PagesCrawling:   counts[models.URLCrawling],
		PagesSkipped:    counts[models.URLSkipped],
		PagesDeadLetter: counts[models.URLDeadLetter],
		ActiveWorkers:   activeWorkers,
	})
}

func (s *Server) listCrawls(w http.ResponseWriter, r *http.Request) {
	limit := httpx.QueryInt(r, "limit", 20, 1, 100)
	offset := httpx.QueryInt(r, "offset", 0, 0, 100_000)

	crawls, err := s.store.ListCrawls(r.Context(), limit, offset)
	if err != nil {
		s.log.Error("list crawls failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not list crawls")
		return
	}
	if crawls == nil {
		crawls = []*models.Crawl{}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"crawls": crawls,
		"limit":  limit,
		"offset": offset,
	})
}

func (s *Server) listCrawlPages(w http.ResponseWriter, r *http.Request) {
	id, ok := s.crawlID(w, r)
	if !ok {
		return
	}
	limit := httpx.QueryInt(r, "limit", 50, 1, 200)
	offset := httpx.QueryInt(r, "offset", 0, 0, 1_000_000)

	pages, err := s.store.ListPagesByCrawl(r.Context(), id, limit, offset)
	if err != nil {
		s.log.Error("list pages failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not list pages")
		return
	}
	if pages == nil {
		pages = []*models.Page{}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"crawl_id": id.String(),
		"pages":    pages,
		"limit":    limit,
		"offset":   offset,
	})
}

func (s *Server) cancelCrawl(w http.ResponseWriter, r *http.Request) {
	id, ok := s.crawlID(w, r)
	if !ok {
		return
	}

	crawl, err := s.store.GetCrawl(r.Context(), id)
	if err != nil {
		s.writeStoreError(w, err, "crawl")
		return
	}
	if crawl.Status.Terminal() {
		httpx.WriteError(w, http.StatusConflict,
			fmt.Sprintf("crawl is already %s", crawl.Status))
		return
	}

	// Flag it in Redis immediately so workers stop wasting requests, then let
	// the scheduler make the state change durable.
	if err := s.cache.MarkCancelled(r.Context(), id.String()); err != nil {
		s.log.Warn("could not set cancellation flag", slog.String("error", err.Error()))
	}
	if err := s.producer.Publish(r.Context(), s.cfg.Kafka.CrawlJobsTopic, id.String(), models.CrawlJobMessage{
		Command:   models.JobCancel,
		CrawlID:   id,
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		s.log.Error("publish cancel failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusServiceUnavailable, "could not enqueue cancellation")
		return
	}

	httpx.WriteJSON(w, http.StatusAccepted, map[string]string{
		"crawl_id": id.String(),
		"status":   "cancelling",
	})
}

// ---------------------------------------------------------------------------
// Workers, search proxy and health
// ---------------------------------------------------------------------------

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.store.ListWorkers(r.Context())
	if err != nil {
		s.log.Error("list workers failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not list workers")
		return
	}
	if workers == nil {
		workers = []*models.Worker{}
	}
	alive := 0
	for _, wk := range workers {
		if wk.Status == models.WorkerAlive {
			alive++
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"workers": workers,
		"alive":   alive,
		"total":   len(workers),
	})
}

// proxySearch forwards the query to the search service so clients only need to
// know one host. The upstream URL comes from configuration, never user input.
func (s *Server) proxySearch(w http.ResponseWriter, r *http.Request) {
	target, err := url.Parse(strings.TrimRight(s.cfg.Search.ServiceURL, "/") + "/api/v1/search")
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, "search service misconfigured")
		return
	}
	target.RawQuery = r.URL.RawQuery

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target.String(), nil)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, "could not build search request")
		return
	}
	if id := w.Header().Get("X-Request-Id"); id != "" {
		req.Header.Set("X-Request-Id", id)
	}

	resp, err := s.search.Do(req)
	if err != nil {
		s.log.Error("search proxy failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusBadGateway, "search service unavailable")
		return
	}
	defer resp.Body.Close()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, io.LimitReader(resp.Body, 8<<20)); err != nil {
		s.log.Warn("copy search response failed", slog.String("error", err.Error()))
	}
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	checks := map[string]string{
		"postgres":       check(s.store.Ping(ctx)),
		"redis":          check(s.cache.Ping(ctx)),
		"kafka":          check(dialAny(ctx, s.cfg.Kafka.Brokers)),
		"search_service": check(s.pingSearch(ctx)),
	}

	status := http.StatusOK
	overall := "ok"
	for _, v := range checks {
		if v != "ok" {
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
	}

	// Prometheus only powers dashboard charts, so it is reported but never
	// degrades the health of the crawl pipeline itself.
	checks["prometheus"] = check(s.prom.Ping(ctx))

	httpx.WriteJSON(w, status, map[string]any{
		"status":  overall,
		"service": s.cfg.ServiceName,
		"checks":  checks,
		"time":    time.Now().UTC(),
	})
}

func (s *Server) pingSearch(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(s.cfg.Search.ServiceURL, "/")+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := s.search.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("search service returned %d", resp.StatusCode)
	}
	return nil
}

func (s *Server) openAPI(w http.ResponseWriter, _ *http.Request) {
	spec, err := specFS.ReadFile("assets/openapi.yaml")
	if err != nil {
		httpx.WriteError(w, http.StatusNotFound, "spec not found")
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(spec)
}

// index points callers at the contract. The UI is served by its own container,
// so the API has no static assets to hand out.
func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		httpx.WriteError(w, http.StatusNotFound, "not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"service": "distributed-crawler-api",
		"version": "v1",
		"openapi": "/openapi.yaml",
		"endpoints": []string{
			"/api/v1/crawls",
			"/api/v1/jobs",
			"/api/v1/workers",
			"/api/v1/stats",
			"/api/v1/domains",
			"/api/v1/metrics/instant",
			"/api/v1/metrics/range",
			"/api/v1/search",
			"/api/v1/health",
		},
	})
}

func (s *Server) crawlID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid crawl id", "id must be a UUID")
		return uuid.Nil, false
	}
	return id, true
}

func (s *Server) writeStoreError(w http.ResponseWriter, err error, resource string) {
	if errors.Is(err, store.ErrNotFound) {
		httpx.WriteError(w, http.StatusNotFound, resource+" not found")
		return
	}
	s.log.Error("store error", slog.String("error", err.Error()))
	httpx.WriteError(w, http.StatusInternalServerError, "internal server error")
}

func check(err error) string {
	if err != nil {
		return err.Error()
	}
	return "ok"
}

func dialAny(ctx context.Context, addrs []string) error {
	var lastErr error
	dialer := net.Dialer{Timeout: 2 * time.Second}
	for _, addr := range addrs {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no brokers configured")
	}
	return lastErr
}
