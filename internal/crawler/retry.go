package crawler

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"net"
	"net/http"
	"time"

	"github.com/saditya/distributed-crawler/internal/urlutil"
)

// Backoff returns the un-jittered exponential delay for a retry attempt.
// Attempt 1 waits base, attempt 2 waits 2*base, attempt 3 waits 4*base, and so
// on, capped at max.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = time.Second
	}
	// Guard against overflow on absurd attempt counts.
	if attempt > 30 {
		return max
	}
	delay := time.Duration(float64(base) * math.Pow(2, float64(attempt-1)))
	if max > 0 && delay > max {
		return max
	}
	return delay
}

// BackoffWithJitter applies "full jitter" to the exponential delay: the actual
// wait is uniformly distributed in [delay/2, delay]. Spreading retries stops a
// fleet of workers from synchronising on a struggling origin server.
func BackoffWithJitter(attempt int, base, max time.Duration) time.Duration {
	delay := Backoff(attempt, base, max)
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int63n(int64(half)+1))
}

// RetryableStatus reports whether an HTTP status warrants another attempt.
func RetryableStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// Retryable classifies a fetch error as transient (worth retrying) or
// permanent. Malformed URLs, unsupported content types, oversized responses and
// blocked hosts can never succeed, so retrying them only wastes capacity.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	switch {
	case errors.Is(err, ErrUnsupportedContent),
		errors.Is(err, ErrResponseTooLarge),
		errors.Is(err, ErrTooManyRedirects),
		errors.Is(err, ErrBlockedHost),
		errors.Is(err, urlutil.ErrInvalidScheme),
		errors.Is(err, urlutil.ErrNoHost),
		errors.Is(err, urlutil.ErrNotAbsolute),
		errors.Is(err, urlutil.ErrPrivateHost),
		errors.Is(err, urlutil.ErrTooLong),
		errors.Is(err, urlutil.ErrEmptyURL),
		errors.Is(err, context.Canceled):
		return false
	}

	var statusErr *StatusError
	if errors.As(err, &statusErr) {
		return RetryableStatus(statusErr.Code)
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		// A name that does not exist will not start existing on retry.
		return !dnsErr.IsNotFound
	}

	// Timeouts and connection resets are the classic transient failures.
	return true
}
