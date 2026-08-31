// Package ratelimit implements a distributed per-domain token bucket in Redis.
//
// The bucket state lives in Redis and every refill/consume cycle runs inside a
// single Lua script, so the limit is enforced across every crawler worker: five
// replicas share one budget per domain instead of getting five times the rate.
package ratelimit

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucket refills lazily based on elapsed time and consumes one token.
// It returns {allowed, wait_ms}.
var tokenBucket = redis.NewScript(`
local key       = KEYS[1]
local rate      = tonumber(ARGV[1])
local burst     = tonumber(ARGV[2])
local now       = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local state  = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts     = tonumber(state[2])

if tokens == nil or ts == nil then
  tokens = burst
  ts = now
end

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local wait_ms = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  wait_ms = math.ceil(((requested - tokens) / rate) * 1000)
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil((burst / rate) * 1000) + 60000)

return {allowed, wait_ms}
`)

// Limiter enforces a shared requests-per-second budget per domain.
type Limiter struct {
	rdb   *redis.Client
	rate  float64
	burst float64
}

// New builds a limiter with the default sustained rate and burst size.
func New(rdb *redis.Client, rate, burst float64) *Limiter {
	if rate <= 0 {
		rate = 1
	}
	if burst < 1 {
		burst = 1
	}
	return &Limiter{rdb: rdb, rate: rate, burst: burst}
}

// Rate returns the configured default rate in requests per second.
func (l *Limiter) Rate() float64 { return l.rate }

// Allow consumes one token for domain using the default rate.
func (l *Limiter) Allow(ctx context.Context, domain string) (bool, time.Duration, error) {
	return l.AllowRate(ctx, domain, l.rate, l.burst)
}

// AllowRate consumes one token using a domain-specific rate. robots.txt
// Crawl-delay directives are applied through this entry point.
func (l *Limiter) AllowRate(ctx context.Context, domain string, rate, burst float64) (bool, time.Duration, error) {
	if rate <= 0 {
		rate = l.rate
	}
	if burst < 1 {
		burst = 1
	}
	res, err := tokenBucket.Run(ctx, l.rdb,
		[]string{"ratelimit:" + domain},
		rate, burst, time.Now().UnixMilli(), 1).Slice()
	if err != nil {
		return false, 0, fmt.Errorf("rate limit check for %s: %w", domain, err)
	}
	if len(res) != 2 {
		return false, 0, fmt.Errorf("rate limit script returned %d values", len(res))
	}
	allowed, _ := res[0].(int64)
	waitMS, _ := res[1].(int64)
	return allowed == 1, time.Duration(waitMS) * time.Millisecond, nil
}

// Wait blocks until a token is available for domain or maxWait elapses. It
// reports whether a token was acquired. Callers that get false should requeue
// the URL instead of hammering the domain.
func (l *Limiter) Wait(ctx context.Context, domain string, rate, burst float64, maxWait time.Duration) (bool, error) {
	deadline := time.Now().Add(maxWait)
	for {
		ok, retryAfter, err := l.AllowRate(ctx, domain, rate, burst)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
		if retryAfter <= 0 {
			retryAfter = 50 * time.Millisecond
		}
		if time.Now().Add(retryAfter).After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(retryAfter):
		}
	}
}

// RateForCrawlDelay converts a robots.txt Crawl-delay into a requests-per-second
// rate, never exceeding the configured default.
func (l *Limiter) RateForCrawlDelay(delay time.Duration) float64 {
	if delay <= 0 {
		return l.rate
	}
	return math.Min(l.rate, 1/delay.Seconds())
}
