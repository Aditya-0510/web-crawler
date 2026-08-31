package crawler

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/PuerkitoBio/goquery"
	"golang.org/x/net/html"

	"github.com/saditya/distributed-crawler/internal/urlutil"
)

// skipTags never contribute visible text and are dropped before extraction.
var skipTags = map[string]bool{
	"script": true, "style": true, "noscript": true, "svg": true, "iframe": true,
	"template": true, "object": true, "embed": true, "canvas": true, "head": true,
	"math": true, "video": true, "audio": true,
}

// blockTags force a line break so that adjacent blocks do not run their words
// together ("<p>foo</p><p>bar</p>" must not become "foobar").
var blockTags = map[string]bool{
	"p": true, "div": true, "br": true, "li": true, "tr": true, "td": true, "th": true,
	"h1": true, "h2": true, "h3": true, "h4": true, "h5": true, "h6": true,
	"section": true, "article": true, "header": true, "footer": true, "nav": true,
	"aside": true, "main": true, "blockquote": true, "pre": true, "ul": true, "ol": true,
	"table": true, "form": true, "figure": true, "figcaption": true, "hr": true,
}

// Document is the structured content extracted from an HTML page.
type Document struct {
	Title       string
	Description string
	Headings    []string
	Text        string
	WordCount   int
	Links       []*urlutil.URL
	ContentHash string
	NoIndex     bool
	NoFollow    bool
}

// ExtractOptions bounds the work and output size of extraction.
type ExtractOptions struct {
	MaxTextBytes int
	MaxLinks     int
	MaxHeadings  int
}

// Extract parses an HTML document and pulls out the fields the indexer needs.
// base is the final URL of the page and is used to resolve relative links.
func Extract(base *url.URL, body []byte, opts ExtractOptions) (*Document, error) {
	if opts.MaxTextBytes <= 0 {
		opts.MaxTextBytes = 200_000
	}
	if opts.MaxLinks <= 0 {
		opts.MaxLinks = 200
	}
	if opts.MaxHeadings <= 0 {
		opts.MaxHeadings = 50
	}

	doc, err := goquery.NewDocumentFromReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("parse html: %w", err)
	}

	out := &Document{}

	out.Title = sanitize(firstNonEmpty(
		strings.TrimSpace(doc.Find("head title").First().Text()),
		attr(doc, `meta[property="og:title"]`, "content"),
		strings.TrimSpace(doc.Find("h1").First().Text()),
	))
	out.Description = sanitize(firstNonEmpty(
		attr(doc, `meta[name="description"]`, "content"),
		attr(doc, `meta[property="og:description"]`, "content"),
	))

	robotsMeta := strings.ToLower(attr(doc, `meta[name="robots"]`, "content"))
	out.NoIndex = strings.Contains(robotsMeta, "noindex")
	out.NoFollow = strings.Contains(robotsMeta, "nofollow")

	seenHeading := make(map[string]bool)
	doc.Find("h1, h2, h3").EachWithBreak(func(_ int, s *goquery.Selection) bool {
		text := sanitize(collapse(s.Text()))
		if text == "" || seenHeading[text] {
			return true
		}
		seenHeading[text] = true
		out.Headings = append(out.Headings, truncate(text, 300))
		return len(out.Headings) < opts.MaxHeadings
	})

	// Drop non-content elements before harvesting text.
	doc.Find("script, style, noscript, svg, iframe, template, object, embed, canvas").Remove()

	var sb strings.Builder
	if bodyNode := doc.Find("body").First(); bodyNode.Length() > 0 {
		for _, n := range bodyNode.Nodes {
			appendText(n, &sb, opts.MaxTextBytes)
		}
	} else {
		for _, n := range doc.Nodes {
			appendText(n, &sb, opts.MaxTextBytes)
		}
	}
	out.Text = sanitize(normalizeLines(sb.String()))
	if len(out.Text) > opts.MaxTextBytes {
		out.Text = truncate(out.Text, opts.MaxTextBytes)
	}
	out.WordCount = len(strings.Fields(out.Text))

	if !out.NoFollow {
		out.Links = extractLinks(doc, base, opts.MaxLinks)
	}

	out.ContentHash = ContentHash(out.Title, out.Text)
	return out, nil
}

// ContentHash is the change-detection fingerprint of a page. Hashing the
// extracted text (rather than the raw HTML) means rotating ads, CSRF tokens and
// timestamps in markup do not cause spurious re-indexing.
func ContentHash(title, text string) string {
	h := sha256.New()
	h.Write([]byte(strings.TrimSpace(title)))
	h.Write([]byte{'\n'})
	h.Write([]byte(strings.TrimSpace(text)))
	return hex.EncodeToString(h.Sum(nil))
}

func extractLinks(doc *goquery.Document, base *url.URL, maxLinks int) []*urlutil.URL {
	seen := make(map[string]bool)
	var links []*urlutil.URL

	doc.Find("a[href]").EachWithBreak(func(_ int, s *goquery.Selection) bool {
		if rel, ok := s.Attr("rel"); ok && strings.Contains(strings.ToLower(rel), "nofollow") {
			return true
		}
		href, ok := s.Attr("href")
		if !ok {
			return true
		}
		resolved, err := urlutil.Resolve(base, href)
		if err != nil {
			return true
		}
		if seen[resolved.Normalized] {
			return true
		}
		seen[resolved.Normalized] = true
		links = append(links, resolved)
		return len(links) < maxLinks
	})
	return links
}

func appendText(n *html.Node, sb *strings.Builder, limit int) {
	if sb.Len() > limit {
		return
	}
	switch n.Type {
	case html.TextNode:
		sb.WriteString(n.Data)
	case html.ElementNode:
		if skipTags[n.Data] {
			return
		}
		if blockTags[n.Data] {
			sb.WriteByte('\n')
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			appendText(c, sb, limit)
		}
		if blockTags[n.Data] {
			sb.WriteByte('\n')
		}
		return
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		appendText(c, sb, limit)
	}
}

func normalizeLines(s string) string {
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		if collapsed := collapse(line); collapsed != "" {
			out = append(out, collapsed)
		}
	}
	return strings.Join(out, "\n")
}

func collapse(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// sanitize removes NUL and other control characters. PostgreSQL rejects NUL in
// text columns, and control characters have no place in indexed content.
func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if r == 0 || unicode.IsControl(r) || !unicode.IsPrint(r) && !unicode.IsSpace(r) {
			return -1
		}
		return r
	}, s)
}

func attr(doc *goquery.Document, selector, name string) string {
	v, _ := doc.Find(selector).First().Attr(name)
	return strings.TrimSpace(v)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := s[:max]
	// Do not split a multi-byte rune.
	for len(cut) > 0 && !utf8.ValidString(cut) {
		cut = cut[:len(cut)-1]
	}
	return strings.TrimSpace(cut)
}
