package crawler

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/saditya/distributed-crawler/internal/urlutil"
)

func TestBackoffIsExponentialAndCapped(t *testing.T) {
	t.Parallel()

	base := time.Second
	max := 30 * time.Second

	assert.Equal(t, 1*time.Second, Backoff(1, base, max))
	assert.Equal(t, 2*time.Second, Backoff(2, base, max))
	assert.Equal(t, 4*time.Second, Backoff(3, base, max))
	assert.Equal(t, 8*time.Second, Backoff(4, base, max))
	assert.Equal(t, 16*time.Second, Backoff(5, base, max))
	assert.Equal(t, max, Backoff(6, base, max), "delay is capped")
	assert.Equal(t, max, Backoff(50, base, max), "no overflow on absurd attempt counts")
	assert.Equal(t, 1*time.Second, Backoff(0, base, max), "attempt is clamped to at least 1")
}

func TestBackoffWithJitterStaysInRange(t *testing.T) {
	t.Parallel()

	base := time.Second
	max := 30 * time.Second
	for attempt := 1; attempt <= 5; attempt++ {
		want := Backoff(attempt, base, max)
		for i := 0; i < 50; i++ {
			got := BackoffWithJitter(attempt, base, max)
			assert.GreaterOrEqual(t, got, want/2, "jittered delay must be at least half the base delay")
			assert.LessOrEqual(t, got, want, "jittered delay must not exceed the base delay")
		}
	}
}

func TestRetryableStatus(t *testing.T) {
	t.Parallel()

	for _, code := range []int{408, 429, 500, 502, 503, 504} {
		assert.True(t, RetryableStatus(code), "status %d should be retried", code)
	}
	for _, code := range []int{200, 301, 400, 401, 403, 404, 410, 451, 501} {
		assert.False(t, RetryableStatus(code), "status %d should not be retried", code)
	}
}

func TestRetryableClassification(t *testing.T) {
	t.Parallel()

	permanent := []error{
		ErrUnsupportedContent,
		ErrResponseTooLarge,
		ErrTooManyRedirects,
		ErrBlockedHost,
		urlutil.ErrInvalidScheme,
		urlutil.ErrPrivateHost,
		urlutil.ErrNoHost,
		urlutil.ErrTooLong,
		context.Canceled,
		&StatusError{Code: 404},
		&net.DNSError{Err: "no such host", IsNotFound: true},
	}
	for _, err := range permanent {
		assert.False(t, Retryable(err), "%v must not be retried", err)
		assert.False(t, Retryable(fmt.Errorf("wrapped: %w", err)), "wrapped %v must not be retried", err)
	}

	transient := []error{
		&StatusError{Code: http.StatusTooManyRequests},
		&StatusError{Code: http.StatusServiceUnavailable},
		context.DeadlineExceeded,
		errors.New("connection reset by peer"),
		&net.DNSError{Err: "server misbehaving", IsTemporary: true},
	}
	for _, err := range transient {
		assert.True(t, Retryable(err), "%v should be retried", err)
	}

	assert.False(t, Retryable(nil))
}
