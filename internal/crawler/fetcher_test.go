package crawler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/saditya/distributed-crawler/internal/config"
)

// testCrawlerConfig allows private hosts because httptest listens on 127.0.0.1.
func testCrawlerConfig() config.Crawler {
	return config.Crawler{
		UserAgent:         "TestBot/1.0",
		RequestTimeout:    3 * time.Second,
		MaxResponseSize:   1024,
		MaxRedirects:      2,
		AllowPrivateHosts: true,
	}
}

func newTestFetcher(t *testing.T, cfg config.Crawler) *Fetcher {
	t.Helper()
	return NewFetcher(NewHTTPClient(cfg), cfg)
}

func TestFetchSuccess(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "TestBot/1.0", r.Header.Get("User-Agent"), "crawler must identify itself")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<html><body><h1>hello</h1></body></html>"))
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	resp, err := f.Fetch(context.Background(), mustURL(t, srv.URL))
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, string(resp.Body), "hello")
	assert.Positive(t, resp.Elapsed)
}

func TestFetchRejectsNonHTML(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pdf")
		_, _ = w.Write([]byte("%PDF-1.4"))
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	_, err := f.Fetch(context.Background(), mustURL(t, srv.URL))

	assert.ErrorIs(t, err, ErrUnsupportedContent)
	assert.False(t, Retryable(err), "unsupported content types must never be retried")
}

func TestFetchEnforcesResponseSizeLimit(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		// Chunked so Content-Length is absent and the reader limit is exercised.
		flusher, _ := w.(http.Flusher)
		for i := 0; i < 40; i++ {
			_, _ = w.Write([]byte(strings.Repeat("a", 128)))
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	_, err := f.Fetch(context.Background(), mustURL(t, srv.URL))

	assert.ErrorIs(t, err, ErrResponseTooLarge)
	assert.False(t, Retryable(err))
}

func TestFetchReturnsStatusError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	resp, err := f.Fetch(context.Background(), mustURL(t, srv.URL))

	var statusErr *StatusError
	require.True(t, errors.As(err, &statusErr))
	assert.Equal(t, http.StatusServiceUnavailable, statusErr.Code)
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.True(t, Retryable(err), "503 is transient")
}

func TestFetchFollowsBoundedRedirects(t *testing.T) {
	t.Parallel()

	var srv *httptest.Server
	hops := 0
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/final" {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html><body>done</body></html>"))
			return
		}
		hops++
		http.Redirect(w, r, srv.URL+"/final", http.StatusFound)
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	resp, err := f.Fetch(context.Background(), mustURL(t, srv.URL+"/start"))
	require.NoError(t, err)

	assert.Equal(t, 1, hops)
	assert.Equal(t, "/final", resp.FinalURL.Path, "the final URL is used as the link resolution base")
}

func TestFetchStopsAtRedirectLimit(t *testing.T) {
	t.Parallel()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, srv.URL+"/next", http.StatusFound)
	}))
	defer srv.Close()

	f := newTestFetcher(t, testCrawlerConfig())
	_, err := f.Fetch(context.Background(), mustURL(t, srv.URL))

	require.Error(t, err)
	assert.Contains(t, err.Error(), ErrTooManyRedirects.Error())
}

func TestFetchBlocksPrivateHostsWhenPolicyEnabled(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html></html>"))
	}))
	defer srv.Close()

	cfg := testCrawlerConfig()
	cfg.AllowPrivateHosts = false

	f := newTestFetcher(t, cfg)
	_, err := f.Fetch(context.Background(), mustURL(t, srv.URL))

	require.Error(t, err, "loopback addresses must be refused by the SSRF guard")
	assert.ErrorIs(t, err, ErrBlockedHost)
	assert.False(t, Retryable(err))
}

func TestFetchHonoursContextCancellation(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.Header().Set("Content-Type", "text/html")
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	f := newTestFetcher(t, testCrawlerConfig())
	_, err := f.Fetch(ctx, mustURL(t, srv.URL))
	require.Error(t, err)
}

func TestIsHTML(t *testing.T) {
	t.Parallel()

	for _, ct := range []string{"text/html", "text/html; charset=utf-8", "application/xhtml+xml", ""} {
		assert.True(t, isHTML(ct), "content type %q", ct)
	}
	for _, ct := range []string{"application/json", "image/png", "application/pdf", "text/plain"} {
		assert.False(t, isHTML(ct), "content type %q", ct)
	}
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err, fmt.Sprintf("parse %q", raw))
	return u
}
