package searchindex

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDocIDIsDeterministic(t *testing.T) {
	t.Parallel()

	a := DocID("https://example.com/page")
	b := DocID("https://example.com/page")
	c := DocID("https://example.com/other")

	assert.Equal(t, a, b, "the same URL must always map to the same document id")
	assert.NotEqual(t, a, c)
	assert.Len(t, a, 64)
}

func TestBuildQueryFullText(t *testing.T) {
	t.Parallel()

	body := BuildQuery(Query{Text: "distributed systems", From: 10, Size: 10})

	assert.Equal(t, 10, body["from"])
	assert.Equal(t, 10, body["size"])
	assert.Equal(t, true, body["track_total_hits"])

	boolQuery := body["query"].(map[string]any)["bool"].(map[string]any)
	multiMatch := boolQuery["must"].(map[string]any)["multi_match"].(map[string]any)

	assert.Equal(t, "distributed systems", multiMatch["query"])
	fields := multiMatch["fields"].([]string)
	assert.Contains(t, fields, "title^4", "titles must outweigh body matches")
	assert.Contains(t, fields, "headings^2")
	assert.Contains(t, fields, "content^1")

	highlight := body["highlight"].(map[string]any)
	assert.Equal(t, []string{"<mark>"}, highlight["pre_tags"])
	assert.Contains(t, highlight["fields"].(map[string]any), "content")

	// The full document body is never shipped back to the client.
	excludes := body["_source"].(map[string]any)["excludes"].([]string)
	assert.Contains(t, excludes, "content")
}

func TestBuildQueryEmptyTextMatchesAll(t *testing.T) {
	t.Parallel()

	body := BuildQuery(Query{Text: "   ", Size: 5})
	boolQuery := body["query"].(map[string]any)["bool"].(map[string]any)

	assert.Contains(t, boolQuery["must"].(map[string]any), "match_all")
}

func TestBuildQueryFilters(t *testing.T) {
	t.Parallel()

	none := BuildQuery(Query{Text: "go"})
	assert.Empty(t, none["query"].(map[string]any)["bool"].(map[string]any)["filter"])

	body := BuildQuery(Query{Text: "go", Domain: "example.com", CrawlID: "abc-123"})
	filters := body["query"].(map[string]any)["bool"].(map[string]any)["filter"].([]any)
	require.Len(t, filters, 2)

	assert.Equal(t, "example.com", filters[0].(map[string]any)["term"].(map[string]any)["domain"])
	assert.Equal(t, "abc-123", filters[1].(map[string]any)["term"].(map[string]any)["crawl_id"])
}

func TestBuildQueryIsSerialisable(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(BuildQuery(Query{Text: "kafka partitions", Domain: "example.com", From: 0, Size: 10}))
	require.NoError(t, err)

	var round map[string]any
	require.NoError(t, json.Unmarshal(raw, &round))
	assert.Contains(t, string(raw), `"multi_match"`)
}
