// Package indexer consumes crawled pages from Kafka and writes them to
// OpenSearch. Keeping indexing on its own topic decouples crawl throughput from
// search-cluster throughput: if OpenSearch is slow or briefly down, crawling
// continues and the backlog drains later.
package indexer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/messaging"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/models"
	"github.com/saditya/distributed-crawler/internal/searchindex"
	"github.com/saditya/distributed-crawler/internal/store"
)

// Indexer turns index-pages messages into OpenSearch documents.
type Indexer struct {
	cfg      *config.Config
	store    *store.Store
	search   *searchindex.Client
	consumer *messaging.Consumer
	log      *slog.Logger
}

// New wires an indexer service.
func New(cfg *config.Config, st *store.Store, search *searchindex.Client, log *slog.Logger) *Indexer {
	return &Indexer{
		cfg:    cfg,
		store:  st,
		search: search,
		log:    log,
		consumer: messaging.NewConsumer(messaging.ConsumerConfig{
			Brokers:     cfg.Kafka.Brokers,
			Topic:       cfg.Kafka.IndexTopic,
			GroupID:     cfg.Kafka.IndexerGroupID,
			Concurrency: 2,
			Logger:      log,
		}),
	}
}

// Run consumes until ctx is cancelled.
func (ix *Indexer) Run(ctx context.Context) error {
	ix.log.Info("indexer started",
		slog.String("topic", ix.cfg.Kafka.IndexTopic),
		slog.String("index", ix.search.Index()),
		slog.Int("batch_size", ix.cfg.Indexer.BatchSize))

	return ix.consumer.RunBatch(ctx, ix.cfg.Indexer.BatchSize, ix.cfg.Indexer.FlushInterval, ix.handleBatch)
}

// Close releases the Kafka readers.
func (ix *Indexer) Close() error { return ix.consumer.Close() }

func (ix *Indexer) handleBatch(ctx context.Context, msgs []kafkago.Message) error {
	start := time.Now()

	pages := make([]models.IndexPageMessage, 0, len(msgs))
	docs := make([]searchindex.Document, 0, len(msgs))
	// Collapse repeats of the same URL within a batch; the last version wins.
	position := make(map[string]int, len(msgs))

	for _, msg := range msgs {
		var page models.IndexPageMessage
		if err := json.Unmarshal(msg.Value, &page); err != nil {
			ix.log.Error("undecodable index message dropped", slog.String("error", err.Error()))
			metrics.IndexingErrorsTotal.WithLabelValues("decode").Inc()
			continue
		}
		doc := searchindex.Document{
			URL:         page.URL,
			Domain:      page.Domain,
			CrawlID:     page.CrawlID.String(),
			Title:       page.Title,
			Description: page.Description,
			Headings:    page.Headings,
			Content:     page.Content,
			WordCount:   page.WordCount,
			HTTPStatus:  page.HTTPStatus,
			ContentType: page.ContentType,
			ContentHash: page.ContentHash,
			CrawledAt:   page.CrawledAt,
			IndexedAt:   time.Now().UTC(),
		}
		if idx, seen := position[page.URL]; seen {
			docs[idx] = doc
			pages[idx] = page
			continue
		}
		position[page.URL] = len(docs)
		docs = append(docs, doc)
		pages = append(pages, page)
	}

	if len(docs) == 0 {
		return nil
	}

	failed, err := ix.search.BulkIndex(ctx, docs)
	metrics.IndexingLatencySeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		metrics.IndexingErrorsTotal.WithLabelValues("bulk").Add(float64(len(docs)))
		return fmt.Errorf("index batch of %d pages: %w", len(docs), err)
	}
	if failed > 0 {
		metrics.IndexingErrorsTotal.WithLabelValues("item").Add(float64(failed))
	}

	indexed := 0
	for _, page := range pages {
		if page.PageID == 0 {
			continue
		}
		newly, err := ix.store.MarkPageIndexed(ctx, page.PageID, page.ContentHash)
		if err != nil {
			return fmt.Errorf("mark page %d indexed: %w", page.PageID, err)
		}
		if newly {
			indexed++
		} else {
			// Duplicate delivery: the document was overwritten in OpenSearch,
			// which is harmless, but the counters must not move.
			metrics.IndexingSkippedTotal.Inc()
		}
	}

	metrics.PagesIndexedTotal.Add(float64(len(docs) - failed))
	ix.log.Info("pages indexed",
		slog.Int("documents", len(docs)),
		slog.Int("newly_indexed", indexed),
		slog.Int("failed", failed),
		slog.Duration("duration", time.Since(start)))
	return nil
}
