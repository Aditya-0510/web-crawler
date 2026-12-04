// Package searchindex wraps OpenSearch: index bootstrapping, bulk document
// writes and query execution. OpenSearch owns relevance ranking — the service
// deliberately does not implement its own scoring.
package searchindex

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	opensearch "github.com/opensearch-project/opensearch-go/v2"
	"github.com/opensearch-project/opensearch-go/v2/opensearchapi"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/models"
)

// Document is the shape of a web page stored in OpenSearch.
type Document struct {
	URL         string    `json:"url"`
	Domain      string    `json:"domain"`
	CrawlID     string    `json:"crawl_id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Headings    []string  `json:"headings"`
	Content     string    `json:"content"`
	WordCount   int       `json:"word_count"`
	HTTPStatus  int       `json:"http_status"`
	ContentType string    `json:"content_type"`
	ContentHash string    `json:"content_hash"`
	CrawledAt   time.Time `json:"crawled_at"`
	IndexedAt   time.Time `json:"indexed_at"`
}

// DocID is the deterministic OpenSearch _id for a URL. Deriving the id from the
// normalized URL makes indexing idempotent: replaying the same Kafka message,
// or re-crawling the page later, overwrites one document instead of creating
// duplicates.
func DocID(normalizedURL string) string {
	sum := sha256.Sum256([]byte(normalizedURL))
	return hex.EncodeToString(sum[:])
}

// Client is a thin, typed wrapper over the OpenSearch REST client.
type Client struct {
	os    *opensearch.Client
	index string
	log   *slog.Logger
}

// New connects to OpenSearch.
func New(cfg config.OpenSearch, log *slog.Logger) (*Client, error) {
	transport := &http.Transport{
		MaxIdleConnsPerHost:   10,
		ResponseHeaderTimeout: 30 * time.Second,
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: cfg.Insecure}, //nolint:gosec // opt-in for local self-signed demo clusters
	}
	client, err := opensearch.NewClient(opensearch.Config{
		Addresses: cfg.Addresses,
		Username:  cfg.Username,
		Password:  cfg.Password,
		Transport: transport,
	})
	if err != nil {
		return nil, fmt.Errorf("create opensearch client: %w", err)
	}
	return &Client{os: client, index: cfg.Index, log: log}, nil
}

// Index returns the configured index name.
func (c *Client) Index() string { return c.index }

// Ping checks cluster availability for health endpoints.
func (c *Client) Ping(ctx context.Context) error {
	res, err := opensearchapi.PingRequest{}.Do(ctx, c.os)
	if err != nil {
		return fmt.Errorf("ping opensearch: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("ping opensearch: %s", res.Status())
	}
	return nil
}

// WaitForCluster blocks until OpenSearch answers or ctx is cancelled.
func (c *Client) WaitForCluster(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		if err := c.Ping(ctx); err == nil {
			return nil
		} else if attempt%5 == 0 {
			c.log.Warn("waiting for opensearch", slog.String("error", err.Error()))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// indexMapping configures analyzers so that full-text fields are stemmed and
// stop-worded, while identifiers stay exact-match keywords.
const indexMapping = `{
  "settings": {
    "index": {
      "number_of_shards": 1,
      "number_of_replicas": 0,
      "refresh_interval": "1s"
    },
    "analysis": {
      "analyzer": {
        "page_text": {
          "type": "custom",
          "tokenizer": "standard",
          "filter": ["lowercase", "english_possessive_stemmer", "english_stop", "english_stemmer"]
        }
      },
      "filter": {
        "english_stop": { "type": "stop", "stopwords": "_english_" },
        "english_stemmer": { "type": "stemmer", "language": "english" },
        "english_possessive_stemmer": { "type": "stemmer", "language": "possessive_english" }
      }
    }
  },
  "mappings": {
    "properties": {
      "url":          { "type": "keyword" },
      "domain":       { "type": "keyword" },
      "crawl_id":     { "type": "keyword" },
      "title":        { "type": "text", "analyzer": "page_text", "fields": { "raw": { "type": "keyword", "ignore_above": 512 } } },
      "description":  { "type": "text", "analyzer": "page_text" },
      "headings":     { "type": "text", "analyzer": "page_text" },
      "content":      { "type": "text", "analyzer": "page_text" },
      "word_count":   { "type": "integer" },
      "http_status":  { "type": "integer" },
      "content_type": { "type": "keyword" },
      "content_hash": { "type": "keyword" },
      "crawled_at":   { "type": "date" },
      "indexed_at":   { "type": "date" }
    }
  }
}`

// EnsureIndex creates the index with its mapping if it does not exist yet.
func (c *Client) EnsureIndex(ctx context.Context) error {
	exists, err := opensearchapi.IndicesExistsRequest{Index: []string{c.index}}.Do(ctx, c.os)
	if err != nil {
		return fmt.Errorf("check index: %w", err)
	}
	defer exists.Body.Close()
	if exists.StatusCode == http.StatusOK {
		return nil
	}

	res, err := opensearchapi.IndicesCreateRequest{
		Index: c.index,
		Body:  strings.NewReader(indexMapping),
	}.Do(ctx, c.os)
	if err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		// Another replica may have won the race; that is fine.
		if strings.Contains(string(body), "resource_already_exists_exception") {
			return nil
		}
		return fmt.Errorf("create index %s: %s: %s", c.index, res.Status(), string(body))
	}
	c.log.Info("opensearch index created", slog.String("index", c.index))
	return nil
}

// BulkIndex writes documents in one round trip. It returns the number of
// documents that failed so the caller can decide whether to retry.
func (c *Client) BulkIndex(ctx context.Context, docs []Document) (failed int, err error) {
	if len(docs) == 0 {
		return 0, nil
	}

	var buf bytes.Buffer
	for _, doc := range docs {
		meta := map[string]any{"index": map[string]any{"_index": c.index, "_id": DocID(doc.URL)}}
		if err := json.NewEncoder(&buf).Encode(meta); err != nil {
			return len(docs), fmt.Errorf("encode bulk meta: %w", err)
		}
		if err := json.NewEncoder(&buf).Encode(doc); err != nil {
			return len(docs), fmt.Errorf("encode bulk document: %w", err)
		}
	}

	res, err := opensearchapi.BulkRequest{Index: c.index, Body: &buf}.Do(ctx, c.os)
	if err != nil {
		return len(docs), fmt.Errorf("bulk request: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return len(docs), fmt.Errorf("bulk request failed: %s: %s", res.Status(), string(body))
	}

	var parsed struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"items"`
	}
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return 0, fmt.Errorf("decode bulk response: %w", err)
	}
	if !parsed.Errors {
		return 0, nil
	}
	for _, item := range parsed.Items {
		for _, op := range item {
			if op.Status >= 300 {
				failed++
				c.log.Error("bulk item failed",
					slog.Int("status", op.Status),
					slog.String("error", string(op.Error)))
			}
		}
	}
	return failed, nil
}

// Refresh makes recently indexed documents visible to search immediately. It is
// used by tests; production relies on the index refresh interval.
func (c *Client) Refresh(ctx context.Context) error {
	res, err := opensearchapi.IndicesRefreshRequest{Index: []string{c.index}}.Do(ctx, c.os)
	if err != nil {
		return fmt.Errorf("refresh index: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("refresh index: %s", res.Status())
	}
	return nil
}

// Query describes a search request.
type Query struct {
	Text    string
	Domain  string
	CrawlID string
	From    int
	Size    int
}

// BuildQuery renders the OpenSearch query body. It is a pure function so the
// query shape can be unit tested without a cluster.
func BuildQuery(q Query) map[string]any {
	var must any
	if strings.TrimSpace(q.Text) == "" {
		must = map[string]any{"match_all": map[string]any{}}
	} else {
		must = map[string]any{
			"multi_match": map[string]any{
				"query": q.Text,
				// Title matches count for far more than body matches; headings
				// and the meta description sit in between.
				"fields":               []string{"title^4", "headings^2", "description^1.5", "content^1"},
				"type":                 "best_fields",
				"tie_breaker":          0.3,
				"minimum_should_match": "2<70%",
				"fuzziness":            "AUTO",
			},
		}
	}

	filters := make([]any, 0, 2)
	if q.Domain != "" {
		filters = append(filters, map[string]any{"term": map[string]any{"domain": q.Domain}})
	}
	if q.CrawlID != "" {
		filters = append(filters, map[string]any{"term": map[string]any{"crawl_id": q.CrawlID}})
	}

	body := map[string]any{
		"from":             q.From,
		"size":             q.Size,
		"track_total_hits": true,
		"query": map[string]any{
			"bool": map[string]any{
				"must":   must,
				"filter": filters,
			},
		},
		"highlight": map[string]any{
			"pre_tags":  []string{"<mark>"},
			"post_tags": []string{"</mark>"},
			"fields": map[string]any{
				"content": map[string]any{"fragment_size": 180, "number_of_fragments": 2, "no_match_size": 180},
				"title":   map[string]any{"number_of_fragments": 0},
			},
		},
		"_source": map[string]any{
			"excludes": []string{"content"},
		},
	}
	return body
}

// Search runs a query and maps the hits into the API response shape.
func (c *Client) Search(ctx context.Context, q Query) (*models.SearchResponse, error) {
	body, err := json.Marshal(BuildQuery(q))
	if err != nil {
		return nil, fmt.Errorf("encode search body: %w", err)
	}

	res, err := opensearchapi.SearchRequest{
		Index: []string{c.index},
		Body:  bytes.NewReader(body),
	}.Do(ctx, c.os)
	if err != nil {
		return nil, fmt.Errorf("search request: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		raw, _ := io.ReadAll(res.Body)
		return nil, fmt.Errorf("search failed: %s: %s", res.Status(), string(raw))
	}

	var parsed struct {
		Took int64 `json:"took"`
		Hits struct {
			Total struct {
				Value int64 `json:"value"`
			} `json:"total"`
			Hits []struct {
				Score     float64             `json:"_score"`
				Source    Document            `json:"_source"`
				Highlight map[string][]string `json:"highlight"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode search response: %w", err)
	}

	out := &models.SearchResponse{
		Query:   q.Text,
		Total:   parsed.Hits.Total.Value,
		TookMS:  parsed.Took,
		Results: make([]models.SearchResult, 0, len(parsed.Hits.Hits)),
	}
	for _, hit := range parsed.Hits.Hits {
		snippet := strings.Join(hit.Highlight["content"], " … ")
		if snippet == "" {
			snippet = hit.Source.Description
		}
		title := hit.Source.Title
		if hl := hit.Highlight["title"]; len(hl) > 0 {
			title = hl[0]
		}
		out.Results = append(out.Results, models.SearchResult{
			URL:       hit.Source.URL,
			Title:     title,
			Domain:    hit.Source.Domain,
			Snippet:   snippet,
			Score:     hit.Score,
			CrawlID:   hit.Source.CrawlID,
			CrawledAt: hit.Source.CrawledAt,
		})
	}
	return out, nil
}
