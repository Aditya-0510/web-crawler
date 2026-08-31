package robots

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeCache stands in for Redis so robots.txt logic can be tested in isolation.
type fakeCache struct {
	mu     sync.Mutex
	values map[string]string
	gets   atomic.Int64
	sets   atomic.Int64
}

func newFakeCache() *fakeCache { return &fakeCache{values: map[string]string{}} }

func (f *fakeCache) GetRobots(_ context.Context, origin string) (string, bool, error) {
	f.gets.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.values[origin]
	return v, ok, nil
}

func (f *fakeCache) SetRobots(_ context.Context, origin, body string) error {
	f.sets.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.values[origin] = body
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newChecker(t *testing.T, c Cache) *Checker {
	t.Helper()
	return NewChecker(c, &http.Client{Timeout: 2 * time.Second}, "TestBot", time.Minute, discardLogger())
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return u
}

func TestCheckHonoursDisallowRules(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/robots.txt", r.URL.Path)
		_, _ = io.WriteString(w, "User-agent: *\nDisallow: /private/\nDisallow: /admin\nAllow: /\n")
	}))
	defer srv.Close()

	checker := newChecker(t, newFakeCache())

	allowed, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/public/page"))
	require.NoError(t, err)
	assert.True(t, allowed.Allowed)

	blocked, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/private/secret.html"))
	require.NoError(t, err)
	assert.False(t, blocked.Allowed)

	blocked2, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/admin"))
	require.NoError(t, err)
	assert.False(t, blocked2.Allowed)
}

func TestCheckAppliesUserAgentSpecificGroup(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "User-agent: *\nDisallow: /\n\nUser-agent: TestBot\nDisallow: /nope\nAllow: /\n")
	}))
	defer srv.Close()

	checker := newChecker(t, newFakeCache())

	allowed, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/anything"))
	require.NoError(t, err)
	assert.True(t, allowed.Allowed, "the group matching our user agent wins over the wildcard group")

	blocked, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/nope"))
	require.NoError(t, err)
	assert.False(t, blocked.Allowed)
}

func TestCheckReadsCrawlDelay(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "User-agent: *\nCrawl-delay: 2\nAllow: /\n")
	}))
	defer srv.Close()

	checker := newChecker(t, newFakeCache())
	decision, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/page"))
	require.NoError(t, err)

	assert.True(t, decision.Allowed)
	assert.Equal(t, 2*time.Second, decision.CrawlDelay)
}

func TestMissingRobotsAllowsEverything(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	checker := newChecker(t, newFakeCache())
	decision, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/anything"))
	require.NoError(t, err)
	assert.True(t, decision.Allowed, "a 404 robots.txt means no restrictions")
}

func TestUnreachableOriginDoesNotBlockCrawling(t *testing.T) {
	t.Parallel()

	checker := newChecker(t, newFakeCache())
	decision, err := checker.Check(context.Background(), mustURL(t, "http://127.0.0.1:1/page"))

	require.NoError(t, err)
	assert.True(t, decision.Allowed, "robots.txt availability must not stall the crawl")
}

func TestRobotsIsFetchedOncePerOrigin(t *testing.T) {
	t.Parallel()

	var fetches atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		_, _ = io.WriteString(w, "User-agent: *\nDisallow: /private/\n")
	}))
	defer srv.Close()

	shared := newFakeCache()
	checker := newChecker(t, shared)

	for i := 0; i < 5; i++ {
		_, err := checker.Check(context.Background(), mustURL(t, srv.URL+"/page"))
		require.NoError(t, err)
	}
	assert.Equal(t, int64(1), fetches.Load(), "robots.txt must be cached, not refetched per URL")
	assert.Equal(t, int64(1), shared.sets.Load(), "the body is shared with other workers through the cache")
}

func TestSecondWorkerReusesSharedCache(t *testing.T) {
	t.Parallel()

	var fetches atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		_, _ = io.WriteString(w, "User-agent: *\nDisallow: /private/\n")
	}))
	defer srv.Close()

	shared := newFakeCache()

	first := newChecker(t, shared)
	_, err := first.Check(context.Background(), mustURL(t, srv.URL+"/page"))
	require.NoError(t, err)

	// A different worker process, same Redis: it must not hit the origin again.
	second := newChecker(t, shared)
	decision, err := second.Check(context.Background(), mustURL(t, srv.URL+"/private/x"))
	require.NoError(t, err)

	assert.False(t, decision.Allowed)
	assert.Equal(t, int64(1), fetches.Load())
}
