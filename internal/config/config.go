// Package config loads all runtime configuration from environment variables.
//
// Nothing about the infrastructure is hardcoded: every address, credential,
// topic name and crawler tuning knob is read from the environment so the same
// binaries run unchanged on a laptop, in Docker Compose or in a cluster.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Kafka holds broker connectivity and topic names.
type Kafka struct {
	Brokers []string

	CrawlJobsTopic  string
	CrawlURLsTopic  string
	ResultsTopic    string
	IndexTopic      string
	DeadLetterTopic string

	CrawlerGroupID   string
	SchedulerGroupID string
	IndexerGroupID   string

	Partitions        int
	ReplicationFactor int
}

// Postgres holds the durable metadata store configuration.
type Postgres struct {
	URL          string
	MaxConns     int32
	MinConns     int32
	MaxConnLife  time.Duration
	MaxConnIdle  time.Duration
	QueryTimeout time.Duration
}

// Redis holds the distributed-state store configuration.
type Redis struct {
	URL       string
	DedupTTL  time.Duration
	RobotsTTL time.Duration
}

// OpenSearch holds search-index connectivity.
type OpenSearch struct {
	Addresses []string
	Username  string
	Password  string
	Index     string
	Insecure  bool
}

// Crawler holds politeness and safety limits for the fetch/extract pipeline.
type Crawler struct {
	UserAgent       string
	RequestTimeout  time.Duration
	MaxResponseSize int64
	MaxRedirects    int
	MaxDepth        int
	MaxPages        int
	MaxRetries      int
	RetryBaseDelay  time.Duration
	RetryMaxDelay   time.Duration
	// RateLimit is the sustained requests-per-second allowed per domain across
	// the whole worker fleet.
	RateLimit float64
	// RateBurst is the bucket size for the per-domain token bucket.
	RateBurst float64
	// RateMaxWait bounds how long a worker blocks waiting for a token before
	// the URL is requeued to Kafka.
	RateMaxWait time.Duration
	// Concurrency is the number of independent Kafka readers (and therefore
	// concurrent fetches) inside a single worker process.
	Concurrency       int
	RespectRobots     bool
	AllowPrivateHosts bool
	HeartbeatInterval time.Duration
	MaxLinksPerPage   int
	MaxTextBytes      int
}

// Indexer holds bulk-indexing behaviour.
type Indexer struct {
	BatchSize     int
	FlushInterval time.Duration
}

// Search holds query-time defaults.
type Search struct {
	DefaultPageSize int
	MaxPageSize     int
	QueryTimeout    time.Duration
	// ServiceURL is used by the API to proxy /search to the search service.
	ServiceURL string
}

// Prometheus is the metrics backend the API reads dashboard time series from.
type Prometheus struct {
	URL     string
	Timeout time.Duration
}

// Server holds HTTP listener settings shared by every service.
type Server struct {
	Addr            string
	MetricsAddr     string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

// Config is the fully resolved configuration for any service in the system.
type Config struct {
	ServiceName string
	Env         string
	LogLevel    string
	InstanceID  string

	Server     Server
	Kafka      Kafka
	Postgres   Postgres
	Redis      Redis
	OpenSearch OpenSearch
	Crawler    Crawler
	Indexer    Indexer
	Search     Search
	Prometheus Prometheus
}

// Load reads configuration for the named service from the environment.
func Load(service string) (*Config, error) {
	host, _ := os.Hostname()
	if host == "" {
		host = "local"
	}

	cfg := &Config{
		ServiceName: service,
		Env:         env("APP_ENV", "development"),
		LogLevel:    env("LOG_LEVEL", "info"),
		InstanceID:  env("INSTANCE_ID", fmt.Sprintf("%s-%s", service, host)),

		Server: Server{
			Addr:            env("HTTP_ADDR", ":8080"),
			MetricsAddr:     env("METRICS_ADDR", ":9100"),
			ReadTimeout:     duration("HTTP_READ_TIMEOUT", 15*time.Second),
			WriteTimeout:    duration("HTTP_WRITE_TIMEOUT", 30*time.Second),
			ShutdownTimeout: duration("SHUTDOWN_TIMEOUT", 25*time.Second),
		},

		Kafka: Kafka{
			Brokers:           list("KAFKA_BROKERS", []string{"localhost:9092"}),
			CrawlJobsTopic:    env("KAFKA_CRAWL_JOBS_TOPIC", "crawl-jobs"),
			CrawlURLsTopic:    env("KAFKA_CRAWL_TOPIC", "crawl-urls"),
			ResultsTopic:      env("KAFKA_RESULTS_TOPIC", "crawl-results"),
			IndexTopic:        env("KAFKA_INDEX_TOPIC", "index-pages"),
			DeadLetterTopic:   env("KAFKA_DEAD_LETTER_TOPIC", "crawl-dead-letter"),
			CrawlerGroupID:    env("KAFKA_CRAWLER_GROUP", "crawler-workers"),
			SchedulerGroupID:  env("KAFKA_SCHEDULER_GROUP", "crawl-scheduler"),
			IndexerGroupID:    env("KAFKA_INDEXER_GROUP", "page-indexers"),
			Partitions:        integer("KAFKA_TOPIC_PARTITIONS", 12),
			ReplicationFactor: integer("KAFKA_REPLICATION_FACTOR", 1),
		},

		Postgres: Postgres{
			URL:          env("POSTGRES_URL", "postgres://crawler:crawler@localhost:5432/crawler?sslmode=disable"),
			MaxConns:     int32(integer("POSTGRES_MAX_CONNS", 10)),
			MinConns:     int32(integer("POSTGRES_MIN_CONNS", 1)),
			MaxConnLife:  duration("POSTGRES_MAX_CONN_LIFETIME", time.Hour),
			MaxConnIdle:  duration("POSTGRES_MAX_CONN_IDLE", 15*time.Minute),
			QueryTimeout: duration("POSTGRES_QUERY_TIMEOUT", 10*time.Second),
		},

		Redis: Redis{
			URL:       env("REDIS_URL", "redis://localhost:6379/0"),
			DedupTTL:  duration("REDIS_DEDUP_TTL", 168*time.Hour),
			RobotsTTL: duration("REDIS_ROBOTS_TTL", time.Hour),
		},

		OpenSearch: OpenSearch{
			Addresses: list("OPENSEARCH_URL", []string{"http://localhost:9200"}),
			Username:  env("OPENSEARCH_USERNAME", ""),
			Password:  env("OPENSEARCH_PASSWORD", ""),
			Index:     env("OPENSEARCH_INDEX", "web-pages"),
			Insecure:  boolean("OPENSEARCH_INSECURE_SKIP_VERIFY", false),
		},

		Crawler: Crawler{
			UserAgent:         env("CRAWLER_USER_AGENT", "DistributedCrawlerBot/1.0 (+https://github.com/saditya/distributed-crawler)"),
			RequestTimeout:    duration("CRAWLER_REQUEST_TIMEOUT", 15*time.Second),
			MaxResponseSize:   int64(integer("CRAWLER_MAX_RESPONSE_SIZE", 2*1024*1024)),
			MaxRedirects:      integer("CRAWLER_MAX_REDIRECTS", 5),
			MaxDepth:          integer("CRAWLER_MAX_DEPTH", 3),
			MaxPages:          integer("CRAWLER_MAX_PAGES", 500),
			MaxRetries:        integer("CRAWLER_MAX_RETRIES", 3),
			RetryBaseDelay:    duration("CRAWLER_RETRY_BASE_DELAY", time.Second),
			RetryMaxDelay:     duration("CRAWLER_RETRY_MAX_DELAY", 30*time.Second),
			RateLimit:         float("CRAWLER_RATE_LIMIT", 2),
			RateBurst:         float("CRAWLER_RATE_BURST", 4),
			RateMaxWait:       duration("CRAWLER_RATE_MAX_WAIT", 5*time.Second),
			Concurrency:       integer("CRAWLER_CONCURRENCY", 4),
			RespectRobots:     boolean("CRAWLER_RESPECT_ROBOTS", true),
			AllowPrivateHosts: boolean("CRAWLER_ALLOW_PRIVATE_HOSTS", false),
			HeartbeatInterval: duration("CRAWLER_HEARTBEAT_INTERVAL", 10*time.Second),
			MaxLinksPerPage:   integer("CRAWLER_MAX_LINKS_PER_PAGE", 200),
			MaxTextBytes:      integer("CRAWLER_MAX_TEXT_BYTES", 200_000),
		},

		Indexer: Indexer{
			BatchSize:     integer("INDEXER_BATCH_SIZE", 50),
			FlushInterval: duration("INDEXER_FLUSH_INTERVAL", 2*time.Second),
		},

		Search: Search{
			DefaultPageSize: integer("SEARCH_DEFAULT_PAGE_SIZE", 10),
			MaxPageSize:     integer("SEARCH_MAX_PAGE_SIZE", 50),
			QueryTimeout:    duration("SEARCH_QUERY_TIMEOUT", 10*time.Second),
			ServiceURL:      env("SEARCH_SERVICE_URL", "http://localhost:8082"),
		},

		Prometheus: Prometheus{
			URL:     env("PROMETHEUS_URL", "http://localhost:9090"),
			Timeout: duration("PROMETHEUS_TIMEOUT", 8*time.Second),
		},
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) validate() error {
	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("config: KAFKA_BROKERS must not be empty")
	}
	if c.Postgres.URL == "" {
		return fmt.Errorf("config: POSTGRES_URL must not be empty")
	}
	if c.Redis.URL == "" {
		return fmt.Errorf("config: REDIS_URL must not be empty")
	}
	if len(c.OpenSearch.Addresses) == 0 {
		return fmt.Errorf("config: OPENSEARCH_URL must not be empty")
	}
	if c.Crawler.MaxResponseSize <= 0 {
		return fmt.Errorf("config: CRAWLER_MAX_RESPONSE_SIZE must be > 0")
	}
	if c.Crawler.RateLimit <= 0 {
		return fmt.Errorf("config: CRAWLER_RATE_LIMIT must be > 0")
	}
	if c.Crawler.RateBurst < 1 {
		return fmt.Errorf("config: CRAWLER_RATE_BURST must be >= 1")
	}
	if c.Crawler.Concurrency <= 0 {
		return fmt.Errorf("config: CRAWLER_CONCURRENCY must be > 0")
	}
	if c.Indexer.BatchSize <= 0 {
		return fmt.Errorf("config: INDEXER_BATCH_SIZE must be > 0")
	}
	if c.Search.MaxPageSize < c.Search.DefaultPageSize {
		return fmt.Errorf("config: SEARCH_MAX_PAGE_SIZE must be >= SEARCH_DEFAULT_PAGE_SIZE")
	}
	return nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func list(key string, def []string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return def
	}
	return out
}

func integer(key string, def int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

func float(key string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return def
	}
	return v
}

func boolean(key string, def bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return def
	}
	return v
}

func duration(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	if v, err := time.ParseDuration(raw); err == nil {
		return v
	}
	// Bare numbers are interpreted as seconds for operator convenience.
	if secs, err := strconv.Atoi(raw); err == nil {
		return time.Duration(secs) * time.Second
	}
	return def
}
