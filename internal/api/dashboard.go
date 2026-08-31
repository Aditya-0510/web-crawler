package api

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/saditya/distributed-crawler/internal/httpx"
	"github.com/saditya/distributed-crawler/internal/promapi"
	"github.com/saditya/distributed-crawler/internal/store"
)

// getStats serves the dashboard counters. Everything is derived from
// PostgreSQL, so the numbers are consistent even if Prometheus is unavailable.
func (s *Server) getStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GlobalStats(r.Context(), workerFreshness)
	if err != nil {
		s.log.Error("global stats failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not load statistics")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, stats)
}

func (s *Server) listDomains(w http.ResponseWriter, r *http.Request) {
	limit := httpx.QueryInt(r, "limit", 10, 1, 100)

	domains, err := s.store.TopDomains(r.Context(), limit)
	if err != nil {
		s.log.Error("top domains failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not load domains")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"domains": domains})
}

// listJobs powers the job-monitoring page: every URL with the state it is in,
// how many attempts it has taken, which worker owns it and why it failed.
func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	filter := store.JobFilter{
		States: store.ParseJobStates(query["state"]),
		Domain: strings.TrimSpace(query.Get("domain")),
		Search: strings.TrimSpace(query.Get("q")),
		Limit:  httpx.QueryInt(r, "limit", 50, 1, 200),
		Offset: httpx.QueryInt(r, "offset", 0, 0, 1_000_000),
	}

	if raw := strings.TrimSpace(query.Get("crawl_id")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid crawl_id", "must be a UUID")
			return
		}
		filter.CrawlID = &id
	}
	if len(filter.Search) > 200 {
		httpx.WriteError(w, http.StatusBadRequest, "search term too long")
		return
	}

	jobs, total, err := s.store.ListJobs(r.Context(), filter)
	if err != nil {
		s.log.Error("list jobs failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not list jobs")
		return
	}

	counts, err := s.store.CountJobsByState(r.Context(), filter.CrawlID)
	if err != nil {
		s.log.Error("count jobs failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "could not summarise jobs")
		return
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"jobs":   jobs,
		"counts": counts,
		"total":  total,
		"limit":  filter.Limit,
		"offset": filter.Offset,
	})
}

func (s *Server) instantMetric(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "name is required")
		return
	}

	result, err := s.prom.Instant(r.Context(), name)
	if err != nil {
		s.writeMetricError(w, name, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) rangeMetric(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "name is required")
		return
	}

	minutes := httpx.QueryInt(r, "minutes", 30, 1, 1440)
	step := httpx.QueryInt(r, "step", 15, 5, 3600)

	result, err := s.prom.Range(r.Context(), name,
		time.Duration(minutes)*time.Minute, time.Duration(step)*time.Second)
	if err != nil {
		s.writeMetricError(w, name, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) writeMetricError(w http.ResponseWriter, name string, err error) {
	if errors.Is(err, promapi.ErrUnknownQuery) {
		httpx.WriteError(w, http.StatusBadRequest, "unknown metric", "name must be one of the documented metric keys")
		return
	}
	s.log.Warn("metric query failed", slog.String("metric", name), slog.String("error", err.Error()))
	httpx.WriteError(w, http.StatusServiceUnavailable, "metrics backend unavailable", err.Error())
}
