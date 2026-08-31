package cache

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDedupKeyIsDeterministicAndScoped(t *testing.T) {
	t.Parallel()

	crawlA := "11111111-1111-1111-1111-111111111111"
	crawlB := "22222222-2222-2222-2222-222222222222"
	url := "https://example.com/page"

	assert.Equal(t, DedupKey(crawlA, url), DedupKey(crawlA, url),
		"the same URL in the same crawl must always produce the same key, so every worker agrees")
	assert.NotEqual(t, DedupKey(crawlA, url), DedupKey(crawlB, url),
		"deduplication is scoped per crawl")
	assert.NotEqual(t, DedupKey(crawlA, url), DedupKey(crawlA, url+"?x=1"))
}

func TestDedupKeyIsBounded(t *testing.T) {
	t.Parallel()

	long := "https://example.com/" + strings.Repeat("a", 1500)
	key := DedupKey("11111111-1111-1111-1111-111111111111", long)

	assert.True(t, strings.HasPrefix(key, "dedup:"))
	assert.Less(t, len(key), 80, "hashing keeps Redis keys short regardless of URL length")
}
