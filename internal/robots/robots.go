// Package robots implements robots.txt fetching, parsing and caching.
//
// Results are cached in Redis (shared by every worker) and in a small process
// local map (avoids a Redis round trip per URL). Both honour the configured
// TTL so operators can change a site's rules without restarting the fleet.
package robots

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/temoto/robotstxt"
)

// maxRobotsBytes bounds how much of a robots.txt we are willing to read.
const maxRobotsBytes = 512 * 1024

// Decision is the outcome of a robots.txt lookup.
type Decision struct {
	Allowed    bool
	CrawlDelay time.Duration
}

type entry struct {
	data    *robotstxt.RobotsData
	expires time.Time
}

// Cache is the shared robots.txt store. It is satisfied by the Redis client and
// by a fake in tests.
type Cache interface {
	GetRobots(ctx context.Context, origin string) (string, bool, error)
	SetRobots(ctx context.Context, origin, body string) error
}

// Checker answers "may I fetch this URL?" according to robots.txt.
type Checker struct {
	redis     Cache
	http      *http.Client
	userAgent string
	ttl       time.Duration
	log       *slog.Logger

	mu    sync.RWMutex
	local map[string]entry
}

// NewChecker builds a robots.txt checker. The HTTP client should be the same
// safety-restricted client the crawler uses for page fetches.
func NewChecker(redis Cache, httpClient *http.Client, userAgent string, ttl time.Duration, log *slog.Logger) *Checker {
	if ttl <= 0 {
		ttl = time.Hour
	}
	return &Checker{
		redis:     redis,
		http:      httpClient,
		userAgent: userAgent,
		ttl:       ttl,
		log:       log,
		local:     make(map[string]entry),
	}
}

// Check reports whether u may be fetched and the Crawl-delay that applies.
func (c *Checker) Check(ctx context.Context, u *url.URL) (Decision, error) {
	origin := u.Scheme + "://" + u.Host

	data, err := c.robotsFor(ctx, origin)
	if err != nil {
		// Availability of robots.txt must not block the whole crawl; an
		// unreachable robots.txt is treated as "no rules".
		c.log.Warn("robots.txt unavailable, allowing",
			slog.String("origin", origin), slog.String("error", err.Error()))
		return Decision{Allowed: true}, nil
	}

	group := data.FindGroup(c.userAgent)
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	if u.RawQuery != "" {
		path += "?" + u.RawQuery
	}
	return Decision{Allowed: group.Test(path), CrawlDelay: group.CrawlDelay}, nil
}

func (c *Checker) robotsFor(ctx context.Context, origin string) (*robotstxt.RobotsData, error) {
	now := time.Now()

	c.mu.RLock()
	if e, ok := c.local[origin]; ok && now.Before(e.expires) {
		c.mu.RUnlock()
		return e.data, nil
	}
	c.mu.RUnlock()

	if body, ok, err := c.redis.GetRobots(ctx, origin); err == nil && ok {
		data, perr := robotstxt.FromBytes([]byte(body))
		if perr == nil {
			c.store(origin, data)
			return data, nil
		}
	}

	body, err := c.fetch(ctx, origin)
	if err != nil {
		return nil, err
	}
	data, err := robotstxt.FromBytes(body)
	if err != nil {
		// A malformed robots.txt is treated as permissive, matching the
		// behaviour of major crawlers.
		data, _ = robotstxt.FromBytes(nil)
	}
	if err := c.redis.SetRobots(ctx, origin, string(body)); err != nil {
		c.log.Debug("cache robots.txt failed", slog.String("error", err.Error()))
	}
	c.store(origin, data)
	return data, nil
}

func (c *Checker) store(origin string, data *robotstxt.RobotsData) {
	c.mu.Lock()
	// Keep the process-local map bounded.
	if len(c.local) > 1024 {
		c.local = make(map[string]entry, 64)
	}
	c.local[origin] = entry{data: data, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
}

func (c *Checker) fetch(ctx context.Context, origin string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/robots.txt", nil)
	if err != nil {
		return nil, fmt.Errorf("build robots request: %w", err)
	}
	req.Header.Set("User-Agent", c.userAgent)
	req.Header.Set("Accept", "text/plain,*/*;q=0.8")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch robots.txt: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	switch {
	case resp.StatusCode == http.StatusOK:
		return io.ReadAll(io.LimitReader(resp.Body, maxRobotsBytes))
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		// "Not found" means no restrictions.
		return nil, nil
	default:
		return nil, fmt.Errorf("robots.txt returned status %d", resp.StatusCode)
	}
}
