// Package cache holds the distributed, short-lived crawl state kept in Redis:
// URL deduplication claims, per-crawl page budgets, cancellation flags and the
// robots.txt cache. Everything here is expendable — PostgreSQL remains the
// durable source of truth.
package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/saditya/distributed-crawler/internal/config"
)

// ClaimResult is the outcome of an atomic URL claim.
type ClaimResult int

const (
	// ClaimDuplicate means another worker already owns this URL.
	ClaimDuplicate ClaimResult = iota
	// ClaimGranted means the caller may enqueue/crawl the URL.
	ClaimGranted
	// ClaimBudgetExhausted means the crawl already reached max_pages.
	ClaimBudgetExhausted
)

// Client is the Redis-backed distributed state store.
type Client struct {
	rdb       *redis.Client
	dedupTTL  time.Duration
	robotsTTL time.Duration
}

// claimScript performs deduplication and page-budget reservation atomically so
// that two workers racing on the same URL cannot both win, and the fleet can
// never enqueue more than max_pages URLs for a crawl.
var claimScript = redis.NewScript(`
local dedupKey  = KEYS[1]
local budgetKey = KEYS[2]
local ttl       = tonumber(ARGV[1])
local maxPages  = tonumber(ARGV[2])

if redis.call('EXISTS', dedupKey) == 1 then
  return 0
end

local used = tonumber(redis.call('GET', budgetKey) or '0')
if maxPages > 0 and used >= maxPages then
  return -1
end

redis.call('SET', dedupKey, '1', 'EX', ttl)
redis.call('INCR', budgetKey)
redis.call('EXPIRE', budgetKey, ttl)
return 1
`)

// releaseScript undoes a claim: the dedup key is dropped and the reserved page
// budget is handed back, but only if this caller still held the claim.
var releaseScript = redis.NewScript(`
local dedupKey  = KEYS[1]
local budgetKey = KEYS[2]

if redis.call('DEL', dedupKey) == 1 then
  local used = tonumber(redis.call('GET', budgetKey) or '0')
  if used > 0 then
    redis.call('DECR', budgetKey)
  end
end
return 1
`)

// New connects to Redis.
func New(cfg config.Redis) (*Client, error) {
	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	opts.MaxRetries = 3
	opts.DialTimeout = 5 * time.Second
	opts.ReadTimeout = 3 * time.Second
	opts.WriteTimeout = 3 * time.Second

	return &Client{
		rdb:       redis.NewClient(opts),
		dedupTTL:  cfg.DedupTTL,
		robotsTTL: cfg.RobotsTTL,
	}, nil
}

// Redis exposes the raw client for packages that need it (rate limiter).
func (c *Client) Redis() *redis.Client { return c.rdb }

// Ping checks connectivity.
func (c *Client) Ping(ctx context.Context) error {
	return c.rdb.Ping(ctx).Err()
}

// Close releases the connection pool.
func (c *Client) Close() error { return c.rdb.Close() }

// WaitForRedis blocks until Redis answers or ctx is cancelled.
func (c *Client) WaitForRedis(ctx context.Context) error {
	for {
		if err := c.Ping(ctx); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// DedupKey is the deterministic Redis key for a URL inside a crawl. The URL is
// hashed so that keys stay short and bounded regardless of URL length.
func DedupKey(crawlID, normalizedURL string) string {
	sum := sha256.Sum256([]byte(normalizedURL))
	return "dedup:" + crawlID + ":" + hex.EncodeToString(sum[:16])
}

func budgetKey(crawlID string) string   { return "budget:" + crawlID }
func inflightKey(crawlID string) string { return "inflight:" + crawlID }
func cancelKey(crawlID string) string   { return "cancelled:" + crawlID }
func robotsKey(origin string) string    { return "robots:" + origin }

// ClaimURL atomically deduplicates a URL and reserves one page of the crawl
// budget. Only the first caller for a given normalized URL receives
// ClaimGranted.
func (c *Client) ClaimURL(ctx context.Context, crawlID, normalizedURL string, maxPages int) (ClaimResult, error) {
	res, err := claimScript.Run(ctx, c.rdb,
		[]string{DedupKey(crawlID, normalizedURL), budgetKey(crawlID)},
		int64(c.dedupTTL.Seconds()), maxPages).Int64()
	if err != nil {
		return ClaimDuplicate, fmt.Errorf("claim url: %w", err)
	}
	switch res {
	case 1:
		return ClaimGranted, nil
	case -1:
		return ClaimBudgetExhausted, nil
	default:
		return ClaimDuplicate, nil
	}
}

// ReleaseURL drops a deduplication claim and returns the reserved page budget
// so the URL can be enqueued again. It is used when publishing fails and when a
// job is reclaimed from a dead worker.
func (c *Client) ReleaseURL(ctx context.Context, crawlID, normalizedURL string) error {
	err := releaseScript.Run(ctx, c.rdb,
		[]string{DedupKey(crawlID, normalizedURL), budgetKey(crawlID)}).Err()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("release url claim: %w", err)
	}
	return nil
}

// PagesReserved returns how much of the crawl's page budget is consumed.
func (c *Client) PagesReserved(ctx context.Context, crawlID string) (int64, error) {
	n, err := c.rdb.Get(ctx, budgetKey(crawlID)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read page budget: %w", err)
	}
	return n, nil
}

// AddInFlight adjusts the number of outstanding crawl jobs and returns the new
// value. The scheduler uses it to detect that a crawl has drained.
func (c *Client) AddInFlight(ctx context.Context, crawlID string, delta int64) (int64, error) {
	pipe := c.rdb.TxPipeline()
	incr := pipe.IncrBy(ctx, inflightKey(crawlID), delta)
	pipe.Expire(ctx, inflightKey(crawlID), c.dedupTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, fmt.Errorf("update in-flight counter: %w", err)
	}
	return incr.Val(), nil
}

// InFlight reads the number of outstanding jobs for a crawl.
func (c *Client) InFlight(ctx context.Context, crawlID string) (int64, error) {
	n, err := c.rdb.Get(ctx, inflightKey(crawlID)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read in-flight counter: %w", err)
	}
	return n, nil
}

// MarkCancelled publishes a cancellation flag that every worker checks before
// spending time on a URL.
func (c *Client) MarkCancelled(ctx context.Context, crawlID string) error {
	if err := c.rdb.Set(ctx, cancelKey(crawlID), "1", c.dedupTTL).Err(); err != nil {
		return fmt.Errorf("mark crawl cancelled: %w", err)
	}
	return nil
}

// IsCancelled reports whether a crawl has been cancelled.
func (c *Client) IsCancelled(ctx context.Context, crawlID string) (bool, error) {
	n, err := c.rdb.Exists(ctx, cancelKey(crawlID)).Result()
	if err != nil {
		return false, fmt.Errorf("check crawl cancelled: %w", err)
	}
	return n > 0, nil
}

// GetRobots returns a cached robots.txt body.
func (c *Client) GetRobots(ctx context.Context, origin string) (string, bool, error) {
	body, err := c.rdb.Get(ctx, robotsKey(origin)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("get robots cache: %w", err)
	}
	return body, true, nil
}

// SetRobots caches a robots.txt body for the configured TTL.
func (c *Client) SetRobots(ctx context.Context, origin, body string) error {
	if err := c.rdb.Set(ctx, robotsKey(origin), body, c.robotsTTL).Err(); err != nil {
		return fmt.Errorf("set robots cache: %w", err)
	}
	return nil
}
