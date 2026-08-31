// Package promapi is a minimal Prometheus query client used by the API to
// serve dashboard time series.
//
// Only a fixed allow-list of queries can be executed. The UI selects a query by
// name, never by sending PromQL, so an API client cannot craft an expensive or
// hostile expression.
package promapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/saditya/distributed-crawler/internal/config"
)

// ErrUnknownQuery is returned when a caller asks for a query that is not on the
// allow-list.
var ErrUnknownQuery = errors.New("unknown metric query")

// Query is an allow-listed PromQL expression plus how to label its series.
type Query struct {
	// Expr is the PromQL to execute.
	Expr string
	// Legend names the series. Labels are substituted, so "{{topic}}" becomes
	// the value of the topic label.
	Legend string
	// Unit is a display hint for the frontend.
	Unit string
}

// Queries is the complete set of metrics the dashboard may request.
var Queries = map[string]Query{
	"crawl_throughput": {
		Expr:   `sum(rate(pages_crawled_total[1m]))`,
		Legend: "pages/s",
		Unit:   "rate",
	},
	"discovery_throughput": {
		Expr:   `sum(rate(urls_discovered_total[1m]))`,
		Legend: "urls/s",
		Unit:   "rate",
	},
	"index_throughput": {
		Expr:   `sum(rate(pages_indexed_total[1m]))`,
		Legend: "docs/s",
		Unit:   "rate",
	},
	"crawl_failures": {
		Expr:   `sum by (reason) (rate(pages_failed_total[1m]))`,
		Legend: "{{reason}}",
		Unit:   "rate",
	},
	"crawl_retries": {
		Expr:   `sum(rate(crawl_retries_total[1m]))`,
		Legend: "retries/s",
		Unit:   "rate",
	},
	"http_status_distribution": {
		Expr:   `sum by (status_class) (http_requests_total)`,
		Legend: "{{status_class}}",
		Unit:   "count",
	},
	"consumer_lag": {
		Expr:   `sum by (topic) (consumer_lag)`,
		Legend: "{{topic}}",
		Unit:   "messages",
	},
	"consumer_lag_total": {
		Expr:   `sum(consumer_lag)`,
		Legend: "lag",
		Unit:   "messages",
	},
	"search_latency_p95": {
		Expr:   `histogram_quantile(0.95, sum by (le) (rate(search_latency_seconds_bucket[5m])))`,
		Legend: "p95",
		Unit:   "seconds",
	},
	"search_latency": {
		Expr:   `histogram_quantile(0.95, sum by (le) (rate(search_latency_seconds_bucket[5m])))`,
		Legend: "p95 latency",
		Unit:   "seconds",
	},
	"crawl_latency_p95": {
		Expr:   `histogram_quantile(0.95, sum by (le) (rate(crawl_latency_seconds_bucket[5m])))`,
		Legend: "p95",
		Unit:   "seconds",
	},
	"indexing_latency_p95": {
		Expr:   `histogram_quantile(0.95, sum by (le) (rate(indexing_latency_seconds_bucket[5m])))`,
		Legend: "p95",
		Unit:   "seconds",
	},
	"error_rate": {
		// Share of crawl attempts that fail, over the last five minutes.
		Expr:   `sum(rate(pages_failed_total[5m])) / clamp_min(sum(rate(pages_failed_total[5m])) + sum(rate(pages_crawled_total[5m])), 0.0001)`,
		Legend: "error rate",
		Unit:   "ratio",
	},
	"search_requests": {
		Expr:   `sum by (status) (rate(search_requests_total[1m]))`,
		Legend: "{{status}}",
		Unit:   "rate",
	},
	"active_workers": {
		Expr:   `max(active_workers)`,
		Legend: "workers",
		Unit:   "count",
	},
	"dedup_hits": {
		Expr:   `sum(dedup_hits_total)`,
		Legend: "deduplicated",
		Unit:   "count",
	},
}

// Point is one sample of a time series.
type Point struct {
	Timestamp int64   `json:"t"`
	Value     float64 `json:"v"`
}

// Series is a labelled sequence of samples.
type Series struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Points []Point           `json:"points,omitempty"`
	// Value carries the single sample of an instant query.
	Value float64 `json:"value"`
}

// Result is the response of an instant or range query.
type Result struct {
	Metric string   `json:"metric"`
	Unit   string   `json:"unit"`
	Series []Series `json:"series"`
}

// Client talks to the Prometheus HTTP API.
type Client struct {
	base string
	http *http.Client
}

// New builds a Prometheus client.
func New(cfg config.Prometheus) *Client {
	return &Client{
		base: strings.TrimRight(cfg.URL, "/"),
		http: &http.Client{Timeout: cfg.Timeout},
	}
}

// Available reports whether a Prometheus URL is configured.
func (c *Client) Available() bool { return c.base != "" }

// Ping checks that Prometheus is reachable.
func (c *Client) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/-/healthy", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("ping prometheus: %w", err)
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("prometheus returned %d", resp.StatusCode)
	}
	return nil
}

// Instant evaluates an allow-listed query at the current moment.
func (c *Client) Instant(ctx context.Context, name string) (*Result, error) {
	q, ok := Queries[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownQuery, name)
	}

	params := url.Values{}
	params.Set("query", q.Expr)

	var payload vectorResponse
	if err := c.get(ctx, "/api/v1/query", params, &payload); err != nil {
		return nil, err
	}

	out := &Result{Metric: name, Unit: q.Unit, Series: make([]Series, 0, len(payload.Data.Result))}
	for _, item := range payload.Data.Result {
		value, err := sampleValue(item.Value)
		if err != nil {
			continue
		}
		out.Series = append(out.Series, Series{
			Name:   renderLegend(q.Legend, item.Metric),
			Labels: item.Metric,
			Value:  value,
		})
	}
	sortSeries(out.Series)
	return out, nil
}

// Range evaluates an allow-listed query over a window ending now.
func (c *Client) Range(ctx context.Context, name string, window, step time.Duration) (*Result, error) {
	q, ok := Queries[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownQuery, name)
	}

	end := time.Now()
	start := end.Add(-window)

	params := url.Values{}
	params.Set("query", q.Expr)
	params.Set("start", strconv.FormatInt(start.Unix(), 10))
	params.Set("end", strconv.FormatInt(end.Unix(), 10))
	params.Set("step", strconv.Itoa(int(step.Seconds()))+"s")

	var payload matrixResponse
	if err := c.get(ctx, "/api/v1/query_range", params, &payload); err != nil {
		return nil, err
	}

	out := &Result{Metric: name, Unit: q.Unit, Series: make([]Series, 0, len(payload.Data.Result))}
	for _, item := range payload.Data.Result {
		points := make([]Point, 0, len(item.Values))
		for _, raw := range item.Values {
			value, err := sampleValue(raw)
			if err != nil {
				continue
			}
			ts, err := sampleTimestamp(raw)
			if err != nil {
				continue
			}
			points = append(points, Point{Timestamp: ts, Value: value})
		}
		out.Series = append(out.Series, Series{
			Name:   renderLegend(q.Legend, item.Metric),
			Labels: item.Metric,
			Points: points,
		})
	}
	sortSeries(out.Series)
	return out, nil
}

func (c *Client) get(ctx context.Context, path string, params url.Values, dst any) error {
	if c.base == "" {
		return errors.New("promapi: no prometheus url configured")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path+"?"+params.Encode(), nil)
	if err != nil {
		return fmt.Errorf("build prometheus request: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("query prometheus: %w", err)
	}
	defer drain(resp)

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("prometheus returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(dst); err != nil {
		return fmt.Errorf("decode prometheus response: %w", err)
	}
	return nil
}

type vectorResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

type matrixResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// Prometheus encodes samples as [unix_seconds, "value"].
func sampleValue(raw []any) (float64, error) {
	if len(raw) < 2 {
		return 0, errors.New("malformed sample")
	}
	str, ok := raw[1].(string)
	if !ok {
		return 0, errors.New("sample value is not a string")
	}
	v, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return 0, err
	}
	return v, nil
}

func sampleTimestamp(raw []any) (int64, error) {
	if len(raw) < 1 {
		return 0, errors.New("malformed sample")
	}
	seconds, ok := raw[0].(float64)
	if !ok {
		return 0, errors.New("sample timestamp is not a number")
	}
	return int64(seconds * 1000), nil
}

func renderLegend(legend string, labels map[string]string) string {
	if legend == "" {
		return "value"
	}
	out := legend
	for k, v := range labels {
		out = strings.ReplaceAll(out, "{{"+k+"}}", v)
	}
	// Any placeholder we could not resolve is dropped rather than shown raw.
	if strings.Contains(out, "{{") {
		if name, ok := labels["__name__"]; ok {
			return name
		}
		return "value"
	}
	return out
}

func sortSeries(series []Series) {
	sort.Slice(series, func(i, j int) bool { return series[i].Name < series[j].Name })
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}
