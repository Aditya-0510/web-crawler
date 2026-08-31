// Package messaging wraps the Kafka producer/consumer plumbing shared by all
// services: topic bootstrapping, JSON publishing and consumer-group loops with
// manual offset commits.
package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/saditya/distributed-crawler/internal/metrics"
)

// TopicSpec describes a topic that must exist before the system can run.
type TopicSpec struct {
	Name       string
	Partitions int
	Replicas   int
}

// EnsureTopics creates the given topics if they do not already exist. It is
// idempotent so every service can call it at start-up without coordination.
func EnsureTopics(ctx context.Context, brokers []string, specs []TopicSpec) error {
	if len(brokers) == 0 {
		return errors.New("messaging: no brokers configured")
	}
	dialer := &kafka.Dialer{Timeout: 10 * time.Second, DualStack: true}

	conn, err := dialer.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		return fmt.Errorf("dial kafka: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("find controller: %w", err)
	}
	ctrlAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))

	ctrlConn, err := dialer.DialContext(ctx, "tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("dial controller %s: %w", ctrlAddr, err)
	}
	defer ctrlConn.Close()

	configs := make([]kafka.TopicConfig, 0, len(specs))
	for _, s := range specs {
		configs = append(configs, kafka.TopicConfig{
			Topic:             s.Name,
			NumPartitions:     s.Partitions,
			ReplicationFactor: s.Replicas,
		})
	}
	if err := ctrlConn.CreateTopics(configs...); err != nil {
		if strings.Contains(err.Error(), "already exists") {
			return nil
		}
		return fmt.Errorf("create topics: %w", err)
	}
	return nil
}

// WaitForBrokers blocks until at least one broker answers or ctx is done.
func WaitForBrokers(ctx context.Context, brokers []string, log *slog.Logger) error {
	dialer := &kafka.Dialer{Timeout: 5 * time.Second, DualStack: true}
	for attempt := 1; ; attempt++ {
		conn, err := dialer.DialContext(ctx, "tcp", brokers[0])
		if err == nil {
			_ = conn.Close()
			return nil
		}
		log.Warn("waiting for kafka", slog.Int("attempt", attempt), slog.String("error", err.Error()))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// Producer publishes JSON-encoded messages to Kafka.
type Producer struct {
	writer *kafka.Writer
}

// NewProducer builds a synchronous, fully acknowledged producer.
func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchTimeout:           20 * time.Millisecond,
			WriteTimeout:           15 * time.Second,
			Compression:            kafka.Snappy,
			MaxAttempts:            5,
		},
	}
}

// Publish serialises payload as JSON and writes it to topic under key. The key
// determines the partition, which is how work is spread across workers.
func (p *Producer) Publish(ctx context.Context, topic, key string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal message for %s: %w", topic, err)
	}
	msg := kafka.Message{Topic: topic, Key: []byte(key), Value: body, Time: time.Now().UTC()}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	metrics.MessagesPublishedTotal.WithLabelValues(topic).Inc()
	return nil
}

// PublishBatch writes several messages in one round trip.
func (p *Producer) PublishBatch(ctx context.Context, topic string, keys []string, payloads []any) error {
	if len(keys) != len(payloads) {
		return errors.New("messaging: keys and payloads length mismatch")
	}
	msgs := make([]kafka.Message, 0, len(payloads))
	for i, payload := range payloads {
		body, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal message for %s: %w", topic, err)
		}
		msgs = append(msgs, kafka.Message{Topic: topic, Key: []byte(keys[i]), Value: body, Time: time.Now().UTC()})
	}
	if len(msgs) == 0 {
		return nil
	}
	if err := p.writer.WriteMessages(ctx, msgs...); err != nil {
		return fmt.Errorf("publish batch to %s: %w", topic, err)
	}
	metrics.MessagesPublishedTotal.WithLabelValues(topic).Add(float64(len(msgs)))
	return nil
}

// Close flushes and closes the underlying writer.
func (p *Producer) Close() error { return p.writer.Close() }

// Handler processes a single Kafka message. Returning an error means the
// message could not be handled because of an infrastructure problem; the
// consumer retries a bounded number of times before giving up and committing
// so a poison message cannot stall a partition forever.
type Handler func(ctx context.Context, msg kafka.Message) error

// ConsumerConfig configures a consumer-group reader pool.
type ConsumerConfig struct {
	Brokers []string
	Topic   string
	GroupID string
	// Concurrency is the number of independent readers in this process. Each
	// reader is assigned its own partitions by the group coordinator, so work
	// is processed in parallel while offsets stay ordered per partition.
	Concurrency  int
	MinBytes     int
	MaxBytes     int
	MaxWait      time.Duration
	HandlerTries int
	Logger       *slog.Logger
}

// Consumer runs a pool of consumer-group readers.
type Consumer struct {
	cfg     ConsumerConfig
	readers []*kafka.Reader
	log     *slog.Logger
}

// NewConsumer builds the reader pool. Nothing is fetched until Run is called.
func NewConsumer(cfg ConsumerConfig) *Consumer {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.MinBytes == 0 {
		cfg.MinBytes = 1
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 10 << 20
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 500 * time.Millisecond
	}
	if cfg.HandlerTries <= 0 {
		cfg.HandlerTries = 3
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	readers := make([]*kafka.Reader, 0, cfg.Concurrency)
	for i := 0; i < cfg.Concurrency; i++ {
		readers = append(readers, kafka.NewReader(kafka.ReaderConfig{
			Brokers:        cfg.Brokers,
			GroupID:        cfg.GroupID,
			Topic:          cfg.Topic,
			MinBytes:       cfg.MinBytes,
			MaxBytes:       cfg.MaxBytes,
			MaxWait:        cfg.MaxWait,
			CommitInterval: 0, // manual commits: at-least-once delivery
			StartOffset:    kafka.FirstOffset,
			ErrorLogger:    kafka.LoggerFunc(func(msg string, args ...any) { cfg.Logger.Debug(fmt.Sprintf(msg, args...)) }),
		}))
	}
	return &Consumer{cfg: cfg, readers: readers, log: cfg.Logger}
}

// Run consumes until ctx is cancelled, then returns after the in-flight
// messages of every reader have been committed.
func (c *Consumer) Run(ctx context.Context, handler Handler) error {
	var wg sync.WaitGroup
	for i, r := range c.readers {
		wg.Add(1)
		go func(idx int, reader *kafka.Reader) {
			defer wg.Done()
			c.loop(ctx, idx, reader, handler)
		}(i, r)
	}

	lagCtx, cancelLag := context.WithCancel(ctx)
	go c.reportLag(lagCtx)

	wg.Wait()
	cancelLag()
	return nil
}

func (c *Consumer) loop(ctx context.Context, idx int, reader *kafka.Reader, handler Handler) {
	log := c.log.With(slog.String("topic", c.cfg.Topic), slog.Int("reader", idx))
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				log.Info("consumer stopping")
				return
			}
			log.Error("fetch message failed", slog.String("error", err.Error()))
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}

		// Detach from ctx so an in-flight message is finished during shutdown.
		workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		handleErr := c.handleWithRetry(workCtx, handler, msg, log)
		cancel()

		if handleErr != nil {
			metrics.MessagesFailedTotal.WithLabelValues(c.cfg.Topic, c.cfg.GroupID).Inc()
			log.Error("message permanently unhandled, committing to avoid partition stall",
				slog.String("error", handleErr.Error()),
				slog.Int("partition", msg.Partition),
				slog.Int64("offset", msg.Offset))
		} else {
			metrics.MessagesProcessedTotal.WithLabelValues(c.cfg.Topic, c.cfg.GroupID).Inc()
		}

		commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		if err := reader.CommitMessages(commitCtx, msg); err != nil {
			log.Error("commit failed", slog.String("error", err.Error()))
		}
		commitCancel()

		if ctx.Err() != nil {
			log.Info("consumer stopped after committing in-flight message")
			return
		}
	}
}

func (c *Consumer) handleWithRetry(ctx context.Context, handler Handler, msg kafka.Message, log *slog.Logger) error {
	var err error
	for attempt := 1; attempt <= c.cfg.HandlerTries; attempt++ {
		if err = handler(ctx, msg); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		log.Warn("handler failed, retrying",
			slog.Int("attempt", attempt),
			slog.String("error", err.Error()))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	return err
}

func (c *Consumer) reportLag(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, r := range c.readers {
				stats := r.Stats()
				metrics.ConsumerLag.WithLabelValues(c.cfg.Topic, c.cfg.GroupID, stats.Partition).Set(float64(stats.Lag))
			}
		}
	}
}

// Close shuts down every reader.
func (c *Consumer) Close() error {
	var firstErr error
	for _, r := range c.readers {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// BatchHandler processes a group of messages at once.
type BatchHandler func(ctx context.Context, msgs []kafka.Message) error

// RunBatch consumes messages in batches of up to size, flushing after interval
// even if the batch is not full. Offsets are committed only after the whole
// batch has been handled, preserving at-least-once delivery.
func (c *Consumer) RunBatch(ctx context.Context, size int, interval time.Duration, handler BatchHandler) error {
	if size <= 0 {
		size = 1
	}
	if interval <= 0 {
		interval = time.Second
	}

	var wg sync.WaitGroup
	for i, r := range c.readers {
		wg.Add(1)
		go func(idx int, reader *kafka.Reader) {
			defer wg.Done()
			c.batchLoop(ctx, idx, reader, size, interval, handler)
		}(i, r)
	}

	lagCtx, cancelLag := context.WithCancel(ctx)
	go c.reportLag(lagCtx)

	wg.Wait()
	cancelLag()
	return nil
}

func (c *Consumer) batchLoop(ctx context.Context, idx int, reader *kafka.Reader, size int, interval time.Duration, handler BatchHandler) {
	log := c.log.With(slog.String("topic", c.cfg.Topic), slog.Int("reader", idx))

	for {
		batch, err := c.collectBatch(ctx, reader, size, interval)
		if err != nil {
			if ctx.Err() != nil {
				log.Info("batch consumer stopping")
				return
			}
			log.Error("fetch batch failed", slog.String("error", err.Error()))
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if len(batch) == 0 {
			if ctx.Err() != nil {
				return
			}
			continue
		}

		workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		handleErr := c.handleBatchWithRetry(workCtx, handler, batch, log)
		cancel()

		if handleErr != nil {
			metrics.MessagesFailedTotal.WithLabelValues(c.cfg.Topic, c.cfg.GroupID).Add(float64(len(batch)))
			log.Error("batch permanently unhandled, committing to avoid partition stall",
				slog.String("error", handleErr.Error()), slog.Int("batch_size", len(batch)))
		} else {
			metrics.MessagesProcessedTotal.WithLabelValues(c.cfg.Topic, c.cfg.GroupID).Add(float64(len(batch)))
		}

		commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		if err := reader.CommitMessages(commitCtx, batch...); err != nil {
			log.Error("commit failed", slog.String("error", err.Error()))
		}
		commitCancel()

		if ctx.Err() != nil {
			log.Info("batch consumer stopped after committing in-flight batch")
			return
		}
	}
}

func (c *Consumer) collectBatch(ctx context.Context, reader *kafka.Reader, size int, interval time.Duration) ([]kafka.Message, error) {
	// The first message blocks until something arrives or shutdown is requested.
	first, err := reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	batch := []kafka.Message{first}

	deadline := time.Now().Add(interval)
	for len(batch) < size {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		waitCtx, cancel := context.WithTimeout(ctx, remaining)
		msg, err := reader.FetchMessage(waitCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				// Shutdown: return what we have so it can be handled and
				// committed rather than reprocessed.
				return batch, nil
			}
			break
		}
		batch = append(batch, msg)
	}
	return batch, nil
}

func (c *Consumer) handleBatchWithRetry(ctx context.Context, handler BatchHandler, batch []kafka.Message, log *slog.Logger) error {
	var err error
	for attempt := 1; attempt <= c.cfg.HandlerTries; attempt++ {
		if err = handler(ctx, batch); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		log.Warn("batch handler failed, retrying",
			slog.Int("attempt", attempt), slog.String("error", err.Error()))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	return err
}
