package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadUsesDefaults(t *testing.T) {
	cfg, err := Load("api")
	require.NoError(t, err)

	assert.Equal(t, "api", cfg.ServiceName)
	assert.Equal(t, []string{"localhost:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, "crawl-urls", cfg.Kafka.CrawlURLsTopic)
	assert.Equal(t, "index-pages", cfg.Kafka.IndexTopic)
	assert.Equal(t, "crawler-workers", cfg.Kafka.CrawlerGroupID)
	assert.Equal(t, "web-pages", cfg.OpenSearch.Index)
	assert.False(t, cfg.Crawler.AllowPrivateHosts, "the SSRF guard is on by default")
	assert.True(t, cfg.Crawler.RespectRobots)
}

func TestLoadReadsEnvironment(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "kafka-1:9092, kafka-2:9092 ,")
	t.Setenv("CRAWLER_REQUEST_TIMEOUT", "45s")
	t.Setenv("CRAWLER_MAX_DEPTH", "7")
	t.Setenv("CRAWLER_RATE_LIMIT", "0.5")
	t.Setenv("CRAWLER_ALLOW_PRIVATE_HOSTS", "true")
	t.Setenv("OPENSEARCH_URL", "http://os-1:9200,http://os-2:9200")

	cfg, err := Load("crawler-worker")
	require.NoError(t, err)

	assert.Equal(t, []string{"kafka-1:9092", "kafka-2:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, 45*time.Second, cfg.Crawler.RequestTimeout)
	assert.Equal(t, 7, cfg.Crawler.MaxDepth)
	assert.InDelta(t, 0.5, cfg.Crawler.RateLimit, 1e-9)
	assert.True(t, cfg.Crawler.AllowPrivateHosts)
	assert.Len(t, cfg.OpenSearch.Addresses, 2)
}

func TestDurationsAcceptBareSeconds(t *testing.T) {
	t.Setenv("CRAWLER_REQUEST_TIMEOUT", "30")
	cfg, err := Load("api")
	require.NoError(t, err)
	assert.Equal(t, 30*time.Second, cfg.Crawler.RequestTimeout)
}

func TestInvalidValuesFallBackToDefaults(t *testing.T) {
	t.Setenv("CRAWLER_MAX_DEPTH", "not-a-number")
	cfg, err := Load("api")
	require.NoError(t, err)
	assert.Equal(t, 3, cfg.Crawler.MaxDepth)
}

func TestValidationRejectsBrokenConfiguration(t *testing.T) {
	t.Setenv("CRAWLER_RATE_LIMIT", "0")
	_, err := Load("api")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CRAWLER_RATE_LIMIT")
}
