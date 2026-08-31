// Package bootstrap centralises the start-up sequence shared by every service:
// configuration, logging, signal handling and Kafka topic creation.
package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/logging"
	"github.com/saditya/distributed-crawler/internal/messaging"
)

// Init loads configuration and installs the structured logger.
func Init(service string) (*config.Config, *slog.Logger, error) {
	cfg, err := config.Load(service)
	if err != nil {
		return nil, nil, fmt.Errorf("load config: %w", err)
	}
	log := logging.New(service, cfg.InstanceID, cfg.LogLevel)
	slog.SetDefault(log)
	return cfg, log, nil
}

// SignalContext returns a context cancelled on SIGINT or SIGTERM, which is what
// drives graceful shutdown in every service.
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGINT, syscall.SIGTERM)
}

// TopicSpecs describes every topic the system needs. Creating them is
// idempotent, so each service can safely run this at start-up.
func TopicSpecs(cfg *config.Config) []messaging.TopicSpec {
	partitions := cfg.Kafka.Partitions
	replicas := cfg.Kafka.ReplicationFactor
	return []messaging.TopicSpec{
		// Crawl work is spread over many partitions: that is what lets a
		// consumer group of N workers process URLs in parallel.
		{Name: cfg.Kafka.CrawlURLsTopic, Partitions: partitions, Replicas: replicas},
		{Name: cfg.Kafka.IndexTopic, Partitions: partitions, Replicas: replicas},
		{Name: cfg.Kafka.ResultsTopic, Partitions: partitions, Replicas: replicas},
		// Control and failure topics carry far less traffic.
		{Name: cfg.Kafka.CrawlJobsTopic, Partitions: 3, Replicas: replicas},
		{Name: cfg.Kafka.DeadLetterTopic, Partitions: 3, Replicas: replicas},
	}
}

// EnsureKafka waits for the brokers and creates the required topics.
func EnsureKafka(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	if err := messaging.WaitForBrokers(ctx, cfg.Kafka.Brokers, log); err != nil {
		return fmt.Errorf("wait for kafka: %w", err)
	}
	if err := messaging.EnsureTopics(ctx, cfg.Kafka.Brokers, TopicSpecs(cfg)); err != nil {
		return fmt.Errorf("ensure topics: %w", err)
	}
	log.Info("kafka topics ready", slog.Int("partitions", cfg.Kafka.Partitions))
	return nil
}

// Fatal logs a start-up failure and exits with a non-zero status.
func Fatal(log *slog.Logger, msg string, err error) {
	if log == nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", msg, err)
		os.Exit(1)
	}
	log.Error(msg, slog.String("error", err.Error()))
	os.Exit(1)
}
