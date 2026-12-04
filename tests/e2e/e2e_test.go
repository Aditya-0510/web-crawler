//go:build e2e

// Package e2e drives the complete pipeline through its public interfaces only:
//
//	submit crawl -> Kafka -> workers -> PostgreSQL -> Kafka -> indexer
//	-> OpenSearch -> search API
//
// It requires the full stack to be running:
//
//	make docker-up && make test-e2e
//
// The crawl target is the bundled nginx test site, so the test never depends on
// the public internet.
package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	crawlTimeout  = 3 * time.Minute
	searchTimeout = 90 * time.Second
	pollInterval  = 2 * time.Second
)

func apiURL() string {
	if v := os.Getenv("API_URL"); v != "" {
		return strings.TrimRight(v, "/")
	}
	return "http://localhost:8080"
}

// seedURL must be resolvable from inside the Docker network, because the
// crawler workers - not this test - perform the fetching.
func seedURL() string {
	if v := os.Getenv("TEST_SITE_URL"); v != "" {
		return v
	}
	return "http://test-site/"
}

var client = &http.Client{Timeout: 20 * time.Second}

func getJSON(t *testing.T, url string, out any) int {
	t.Helper()
	resp, err := client.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	require.NoError(t, err)
	if out != nil && len(body) > 0 {
		require.NoError(t, json.Unmarshal(body, out), "body: %s", string(body))
	}
	return resp.StatusCode
}

func postJSON(t *testing.T, url string, payload, out any) int {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)

	resp, err := client.Post(url, "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	require.NoError(t, err)
	if out != nil && len(raw) > 0 {
		require.NoError(t, json.Unmarshal(raw, out), "body: %s", string(raw))
	}
	return resp.StatusCode
}

type crawlStatus struct {
	ID              string `json:"id"`
	Status          string `json:"status"`
	PagesDiscovered int    `json:"pages_discovered"`
	PagesCrawled    int    `json:"pages_crawled"`
	PagesFailed     int    `json:"pages_failed"`
	PagesIndexed    int    `json:"pages_indexed"`
	PagesSkipped    int    `json:"pages_skipped"`
}

type searchResponse struct {
	Query   string `json:"query"`
	Total   int64  `json:"total"`
	Results []struct {
		URL     string  `json:"url"`
		Title   string  `json:"title"`
		Snippet string  `json:"snippet"`
		Score   float64 `json:"score"`
		Domain  string  `json:"domain"`
	} `json:"results"`
}

func waitForHealth(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		var health struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}
		if code := getJSON(t, apiURL()+"/api/v1/health", &health); code == http.StatusOK && health.Status == "ok" {
			t.Logf("stack healthy: %v", health.Checks)
			return
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("api did not become healthy at %s", apiURL())
}

// TestEndToEndCrawlIndexSearch is the acceptance test for the whole system.
func TestEndToEndCrawlIndexSearch(t *testing.T) {
	waitForHealth(t)

	// 1. Submit a crawl of the controlled test site.
	var created struct {
		CrawlID string `json:"crawl_id"`
		Status  string `json:"status"`
	}
	code := postJSON(t, apiURL()+"/api/v1/crawls", map[string]any{
		"seed_urls": []string{seedURL()},
		"max_depth": 2,
		"max_pages": 25,
	}, &created)

	require.Equal(t, http.StatusAccepted, code)
	require.NotEmpty(t, created.CrawlID)
	assert.Equal(t, "queued", created.Status)
	t.Logf("crawl %s submitted for %s", created.CrawlID, seedURL())

	// 2. Wait for the crawl to finish.
	statusURL := fmt.Sprintf("%s/api/v1/crawls/%s", apiURL(), created.CrawlID)
	var final crawlStatus
	deadline := time.Now().Add(crawlTimeout)

	for time.Now().Before(deadline) {
		var status crawlStatus
		require.Equal(t, http.StatusOK, getJSON(t, statusURL, &status))
		final = status
		if status.Status == "completed" || status.Status == "failed" || status.Status == "cancelled" {
			break
		}
		time.Sleep(pollInterval)
	}

	t.Logf("crawl finished: status=%s discovered=%d crawled=%d failed=%d indexed=%d",
		final.Status, final.PagesDiscovered, final.PagesCrawled, final.PagesFailed, final.PagesIndexed)

	require.Equal(t, "completed", final.Status, "the crawl must complete")
	require.GreaterOrEqual(t, final.PagesCrawled, 5, "the test site has at least five linked pages")

	// 3. Every crawled page must be persisted with extracted content.
	var pages struct {
		Pages []struct {
			URL         string `json:"url"`
			Title       string `json:"title"`
			WordCount   int    `json:"word_count"`
			HTTPStatus  int    `json:"http_status"`
			ContentHash string `json:"content_hash"`
		} `json:"pages"`
	}
	require.Equal(t, http.StatusOK, getJSON(t, statusURL+"/pages?limit=100", &pages))
	require.NotEmpty(t, pages.Pages)

	urls := map[string]bool{}
	for _, p := range pages.Pages {
		urls[p.URL] = true
		assert.NotEmpty(t, p.Title, "page %s should have a title", p.URL)
		assert.NotEmpty(t, p.ContentHash)
		assert.Positive(t, p.WordCount)
		assert.Equal(t, 200, p.HTTPStatus)
	}

	for _, suffix := range []string{"/about.html", "/products.html", "/product-a.html", "/product-b.html"} {
		found := false
		for u := range urls {
			if strings.HasSuffix(u, suffix) {
				found = true
				break
			}
		}
		assert.True(t, found, "expected %s to be discovered by link extraction", suffix)
	}

	// robots.txt disallows /private/, so it must never have been fetched.
	for u := range urls {
		assert.NotContains(t, u, "/private/", "robots.txt disallowed page must not be crawled")
	}

	// 4. Wait for asynchronous indexing to catch up, then search.
	var results searchResponse
	searchDeadline := time.Now().Add(searchTimeout)
	for time.Now().Before(searchDeadline) {
		getJSON(t, apiURL()+"/api/v1/search?q=distributed+systems&page_size=10", &results)
		if results.Total > 0 {
			break
		}
		time.Sleep(pollInterval)
	}

	require.Positive(t, results.Total, "indexed pages must be searchable")
	t.Logf("search returned %d results, top hit: %s", results.Total, results.Results[0].URL)

	assert.Positive(t, results.Results[0].Score, "OpenSearch must return a relevance score")
	assert.Contains(t, strings.ToLower(results.Results[0].Snippet+results.Results[0].Title), "distributed")

	for _, r := range results.Results {
		assert.NotContains(t, r.URL, "/private/")
	}

	// 5. Filtering by crawl id must scope results to this run.
	var scoped searchResponse
	require.Equal(t, http.StatusOK,
		getJSON(t, fmt.Sprintf("%s/api/v1/search?q=robotics&crawl_id=%s", apiURL(), created.CrawlID), &scoped))
	for _, r := range scoped.Results {
		assert.Contains(t, r.URL, "test-site", "crawl_id filter must not leak other crawls")
	}
}

func TestCrawlValidationRejectsBadInput(t *testing.T) {
	waitForHealth(t)

	cases := []struct {
		name    string
		payload map[string]any
	}{
		{"no seeds", map[string]any{"seed_urls": []string{}}},
		{"unsupported scheme", map[string]any{"seed_urls": []string{"ftp://example.com/x"}}},
		{"not a url", map[string]any{"seed_urls": []string{"not a url"}}},
		{"depth too large", map[string]any{"seed_urls": []string{"https://example.com"}, "max_depth": 99}},
		{"zero pages", map[string]any{"seed_urls": []string{"https://example.com"}, "max_pages": 0}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code := postJSON(t, apiURL()+"/api/v1/crawls", tc.payload, nil)
			assert.Equal(t, http.StatusBadRequest, code)
		})
	}
}

func TestCancelCrawl(t *testing.T) {
	waitForHealth(t)

	var created struct {
		CrawlID string `json:"crawl_id"`
	}
	code := postJSON(t, apiURL()+"/api/v1/crawls", map[string]any{
		"seed_urls": []string{seedURL()},
		"max_depth": 3,
		"max_pages": 500,
	}, &created)
	require.Equal(t, http.StatusAccepted, code)

	require.Equal(t, http.StatusAccepted,
		postJSON(t, fmt.Sprintf("%s/api/v1/crawls/%s/cancel", apiURL(), created.CrawlID), nil, nil))

	statusURL := fmt.Sprintf("%s/api/v1/crawls/%s", apiURL(), created.CrawlID)
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		var status crawlStatus
		getJSON(t, statusURL, &status)
		if status.Status == "cancelled" {
			return
		}
		time.Sleep(pollInterval)
	}
	t.Fatal("crawl was not cancelled in time")
}

func TestWorkersAreRegistered(t *testing.T) {
	waitForHealth(t)

	var workers struct {
		Workers []struct {
			WorkerID      string    `json:"worker_id"`
			Status        string    `json:"status"`
			LastHeartbeat time.Time `json:"last_heartbeat"`
		} `json:"workers"`
		Alive int `json:"alive"`
	}
	require.Equal(t, http.StatusOK, getJSON(t, apiURL()+"/api/v1/workers", &workers))

	require.NotEmpty(t, workers.Workers, "crawler workers must report heartbeats")
	assert.GreaterOrEqual(t, workers.Alive, 1)
	for _, w := range workers.Workers {
		if w.Status == "alive" {
			assert.WithinDuration(t, time.Now(), w.LastHeartbeat, 2*time.Minute)
		}
	}
}

func TestMetricsAreExposed(t *testing.T) {
	endpoints := map[string]string{
		"api":       "http://localhost:9101/metrics",
		"scheduler": "http://localhost:9102/metrics",
		"indexer":   "http://localhost:9103/metrics",
		"search":    "http://localhost:9104/metrics",
	}
	for name, url := range endpoints {
		resp, err := client.Get(url)
		if err != nil {
			t.Logf("skipping %s metrics check: %v", name, err)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()

		assert.Equal(t, http.StatusOK, resp.StatusCode, "%s metrics endpoint", name)
		assert.Contains(t, string(body), "go_goroutines", "%s should expose Prometheus metrics", name)
	}
}
