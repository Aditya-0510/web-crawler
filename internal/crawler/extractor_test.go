package crawler

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const samplePage = `<!DOCTYPE html>
<html><head>
  <title>  Introduction to Distributed Systems  </title>
  <meta name="description" content="A short guide to consensus and replication.">
  <style>body { color: red; }</style>
</head>
<body>
  <h1>Distributed Systems</h1>
  <p>Consensus is hard.</p>
  <p>Replication is harder.</p>
  <h2>Consistency models</h2>
  <ul><li>Linearizable</li><li>Eventual</li></ul>
  <a href="/about">About</a>
  <a href="about">Relative about</a>
  <a href="https://other.org/x">External</a>
  <a href="/about#team">Duplicate after normalization</a>
  <a href="/sponsored" rel="nofollow">Sponsored</a>
  <a href="javascript:void(0)">Script link</a>
  <script>var secretToken = "do-not-index";</script>
  <noscript>enable javascript please</noscript>
</body></html>`

func mustParse(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return u
}

func TestExtractContent(t *testing.T) {
	t.Parallel()

	doc, err := Extract(mustParse(t, "https://example.com/docs/index.html"), []byte(samplePage), ExtractOptions{})
	require.NoError(t, err)

	assert.Equal(t, "Introduction to Distributed Systems", doc.Title)
	assert.Equal(t, "A short guide to consensus and replication.", doc.Description)
	assert.Equal(t, []string{"Distributed Systems", "Consistency models"}, doc.Headings)
	assert.Contains(t, doc.Text, "Consensus is hard.")
	assert.Contains(t, doc.Text, "Replication is harder.")
	assert.Positive(t, doc.WordCount)
	assert.NotEmpty(t, doc.ContentHash)
}

func TestExtractDropsNonContentElements(t *testing.T) {
	t.Parallel()

	doc, err := Extract(mustParse(t, "https://example.com/"), []byte(samplePage), ExtractOptions{})
	require.NoError(t, err)

	assert.NotContains(t, doc.Text, "do-not-index", "script contents must not be extracted")
	assert.NotContains(t, doc.Text, "color: red", "style contents must not be extracted")
	assert.NotContains(t, doc.Text, "enable javascript", "noscript contents must not be extracted")
}

func TestExtractSeparatesBlockElements(t *testing.T) {
	t.Parallel()

	doc, err := Extract(mustParse(t, "https://example.com/"), []byte("<html><body><p>foo</p><p>bar</p></body></html>"), ExtractOptions{})
	require.NoError(t, err)
	assert.NotContains(t, doc.Text, "foobar", "adjacent blocks must not be concatenated")
	assert.Contains(t, doc.Text, "foo")
	assert.Contains(t, doc.Text, "bar")
}

func TestExtractLinksAreResolvedNormalizedAndDeduplicated(t *testing.T) {
	t.Parallel()

	doc, err := Extract(mustParse(t, "https://example.com/docs/index.html"), []byte(samplePage), ExtractOptions{})
	require.NoError(t, err)

	got := make([]string, 0, len(doc.Links))
	for _, l := range doc.Links {
		got = append(got, l.Normalized)
	}

	assert.Contains(t, got, "https://example.com/about")
	assert.Contains(t, got, "https://example.com/docs/about")
	assert.Contains(t, got, "https://other.org/x")
	assert.NotContains(t, got, "https://example.com/sponsored", "rel=nofollow links are skipped")

	// "/about" and "/about#team" normalize to the same URL and must appear once.
	count := 0
	for _, u := range got {
		if u == "https://example.com/about" {
			count++
		}
	}
	assert.Equal(t, 1, count)
}

func TestExtractRespectsLimits(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	sb.WriteString("<html><body>")
	for i := 0; i < 100; i++ {
		sb.WriteString(`<a href="/page-`)
		sb.WriteString(strings.Repeat("x", 1))
		sb.WriteString(string(rune('a' + i%26)))
		sb.WriteString(strings.Repeat("y", i))
		sb.WriteString(`">link</a>`)
	}
	sb.WriteString("</body></html>")

	doc, err := Extract(mustParse(t, "https://example.com/"), []byte(sb.String()), ExtractOptions{MaxLinks: 5})
	require.NoError(t, err)
	assert.LessOrEqual(t, len(doc.Links), 5)
}

func TestExtractRespectsMetaRobots(t *testing.T) {
	t.Parallel()

	html := `<html><head><meta name="robots" content="noindex, nofollow"></head>
		<body><a href="/x">x</a></body></html>`
	doc, err := Extract(mustParse(t, "https://example.com/"), []byte(html), ExtractOptions{})
	require.NoError(t, err)

	assert.True(t, doc.NoIndex)
	assert.True(t, doc.NoFollow)
	assert.Empty(t, doc.Links, "nofollow pages must not contribute links")
}

func TestExtractFallsBackForTitleAndDescription(t *testing.T) {
	t.Parallel()

	html := `<html><head>
		<meta property="og:title" content="OG Title">
		<meta property="og:description" content="OG Description">
		</head><body><p>text</p></body></html>`
	doc, err := Extract(mustParse(t, "https://example.com/"), []byte(html), ExtractOptions{})
	require.NoError(t, err)

	assert.Equal(t, "OG Title", doc.Title)
	assert.Equal(t, "OG Description", doc.Description)
}

func TestExtractStripsControlCharacters(t *testing.T) {
	t.Parallel()

	html := "<html><body><p>clean\x00text\x07here</p></body></html>"
	doc, err := Extract(mustParse(t, "https://example.com/"), []byte(html), ExtractOptions{})
	require.NoError(t, err)

	// PostgreSQL rejects NUL bytes in text columns.
	assert.NotContains(t, doc.Text, "\x00")
	assert.NotContains(t, doc.Text, "\x07")
}

func TestContentHashDetectsChange(t *testing.T) {
	t.Parallel()

	a := ContentHash("Title", "some body text")
	b := ContentHash("Title", "some body text")
	c := ContentHash("Title", "different body text")
	d := ContentHash("Other title", "some body text")

	assert.Equal(t, a, b, "identical content must hash identically")
	assert.NotEqual(t, a, c)
	assert.NotEqual(t, a, d)
	assert.Len(t, a, 64, "sha-256 hex digest")
}

func TestContentHashIgnoresSurroundingWhitespace(t *testing.T) {
	t.Parallel()

	assert.Equal(t, ContentHash("Title", "body"), ContentHash("  Title  ", "\n body \n"))
}
