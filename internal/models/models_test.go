package models

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCrawlStateMachine(t *testing.T) {
	t.Parallel()

	allowed := map[CrawlStatus][]CrawlStatus{
		CrawlQueued:  {CrawlRunning, CrawlCancelled, CrawlFailed, CrawlCompleted},
		CrawlRunning: {CrawlCompleted, CrawlFailed, CrawlCancelled},
	}
	for from, targets := range allowed {
		for _, to := range targets {
			assert.True(t, from.CanTransitionTo(to), "%s -> %s must be allowed", from, to)
		}
	}

	forbidden := []struct{ from, to CrawlStatus }{
		{CrawlCompleted, CrawlRunning},
		{CrawlCompleted, CrawlQueued},
		{CrawlFailed, CrawlRunning},
		{CrawlCancelled, CrawlRunning},
		{CrawlRunning, CrawlQueued},
	}
	for _, tc := range forbidden {
		assert.False(t, tc.from.CanTransitionTo(tc.to), "%s -> %s must be rejected", tc.from, tc.to)
	}
}

func TestTerminalStatuses(t *testing.T) {
	t.Parallel()

	assert.False(t, CrawlQueued.Terminal())
	assert.False(t, CrawlRunning.Terminal())
	assert.True(t, CrawlCompleted.Terminal())
	assert.True(t, CrawlFailed.Terminal())
	assert.True(t, CrawlCancelled.Terminal())
}
