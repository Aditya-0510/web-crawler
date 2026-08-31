package urlutil

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseNormalizes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"adds root path", "https://example.com", "https://example.com/"},
		{"keeps root path", "https://example.com/", "https://example.com/"},
		{"drops fragment", "https://example.com/#section", "https://example.com/"},
		{"drops fragment on path", "https://example.com/docs#intro", "https://example.com/docs"},
		{"lowercases scheme and host", "HTTPS://Example.COM/Path", "https://example.com/Path"},
		{"keeps path case", "https://example.com/CaseSensitive", "https://example.com/CaseSensitive"},
		{"drops default http port", "http://example.com:80/a", "http://example.com/a"},
		{"drops default https port", "https://example.com:443/a", "https://example.com/a"},
		{"keeps non default port", "https://example.com:8443/a", "https://example.com:8443/a"},
		{"strips trailing slash", "https://example.com/about/", "https://example.com/about"},
		{"resolves dot segments", "https://example.com/a/./b/../c", "https://example.com/a/c"},
		{"drops trailing dot on host", "https://example.com./a", "https://example.com/a"},
		{"strips credentials", "https://user:pass@example.com/a", "https://example.com/a"},
		{"sorts query parameters", "https://example.com/s?b=2&a=1", "https://example.com/s?a=1&b=2"},
		{"keeps meaningful query", "https://example.com/p?id=7", "https://example.com/p?id=7"},
		{"drops tracking parameters", "https://example.com/p?id=7&utm_source=x&fbclid=y", "https://example.com/p?id=7"},
		{"drops query that is only tracking", "https://example.com/p?utm_source=x", "https://example.com/p"},
		{"decodes unreserved escapes", "https://example.com/%7Euser", "https://example.com/~user"},
		{"uppercases remaining escapes", "https://example.com/a%2fb", "https://example.com/a%2Fb"},
		{"trims surrounding whitespace", "  https://example.com/a  ", "https://example.com/a"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := Parse(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Normalized)
		})
	}
}

func TestNormalizationIsIdempotent(t *testing.T) {
	t.Parallel()

	inputs := []string{
		"https://example.com/a/./b/../c?b=2&a=1#frag",
		"HTTP://Example.com:80/About/",
		"https://example.com/%7Euser?utm_source=x&q=go",
	}
	for _, in := range inputs {
		once, err := Parse(in)
		require.NoError(t, err)
		twice, err := Parse(once.Normalized)
		require.NoError(t, err)
		assert.Equal(t, once.Normalized, twice.Normalized, "normalizing twice must not change the result")
	}
}

func TestDifferentSpellingsCollapseToOneKey(t *testing.T) {
	t.Parallel()

	variants := []string{
		"https://example.com",
		"https://example.com/",
		"https://example.com/#section",
		"https://EXAMPLE.com:443/",
		"https://example.com/?utm_source=twitter",
	}
	want := "https://example.com/"
	for _, v := range variants {
		got, err := Parse(v)
		require.NoError(t, err)
		assert.Equal(t, want, got.Normalized, "input %q", v)
	}
}

func TestParseRejectsInvalidURLs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		in      string
		wantErr error
	}{
		{"empty", "", ErrEmptyURL},
		{"relative", "/just/a/path", ErrNotAbsolute},
		{"ftp scheme", "ftp://example.com/file", ErrInvalidScheme},
		{"javascript scheme", "javascript:alert(1)", ErrInvalidScheme},
		{"mailto", "mailto:a@example.com", ErrInvalidScheme},
		{"no host", "http:///path", ErrNoHost},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := Parse(tc.in)
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestParseRejectsOverlongURLs(t *testing.T) {
	t.Parallel()

	long := "https://example.com/"
	for len(long) <= MaxURLLength {
		long += "abcdefghij"
	}
	_, err := Parse(long)
	assert.ErrorIs(t, err, ErrTooLong)
}

func TestResolve(t *testing.T) {
	t.Parallel()

	base, err := url.Parse("https://example.com/docs/guide/index.html")
	require.NoError(t, err)

	cases := []struct {
		name string
		ref  string
		want string
	}{
		{"absolute", "https://other.org/x", "https://other.org/x"},
		{"root relative", "/about", "https://example.com/about"},
		{"document relative", "faq.html", "https://example.com/docs/guide/faq.html"},
		{"parent relative", "../overview.html", "https://example.com/docs/overview.html"},
		{"protocol relative", "//cdn.example.com/a", "https://cdn.example.com/a"},
		{"query only", "?page=2", "https://example.com/docs/guide/index.html?page=2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := Resolve(base, tc.ref)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Normalized)
		})
	}
}

func TestResolveRejectsNonNavigational(t *testing.T) {
	t.Parallel()

	base, err := url.Parse("https://example.com/")
	require.NoError(t, err)

	for _, ref := range []string{"javascript:void(0)", "mailto:a@b.com", "tel:+123", "#anchor", "data:text/html,x"} {
		_, err := Resolve(base, ref)
		assert.ErrorIs(t, err, ErrInvalidScheme, "reference %q", ref)
	}
}

func TestValidateHostBlocksPrivateTargets(t *testing.T) {
	t.Parallel()

	blocked := []string{
		"localhost", "app.localhost", "printer.local", "db.internal",
		"127.0.0.1", "10.0.0.5", "192.168.1.10", "172.16.4.4",
		"169.254.169.254", "100.64.0.1", "::1", "0.0.0.0",
	}
	for _, host := range blocked {
		assert.ErrorIs(t, ValidateHost(host, false), ErrPrivateHost, "host %q must be blocked", host)
		assert.NoError(t, ValidateHost(host, true), "host %q must be allowed when opted in", host)
	}

	for _, host := range []string{"example.com", "8.8.8.8", "sub.example.co.uk"} {
		assert.NoError(t, ValidateHost(host, false), "host %q must be allowed", host)
	}
}

func TestDomainAllowed(t *testing.T) {
	t.Parallel()

	assert.True(t, DomainAllowed("example.com", nil), "empty allow list permits everything")
	assert.True(t, DomainAllowed("example.com", []string{"example.com"}))
	assert.True(t, DomainAllowed("blog.example.com", []string{"example.com"}), "subdomains are included")
	assert.True(t, DomainAllowed("blog.example.com", []string{"*.example.com"}))
	assert.False(t, DomainAllowed("notexample.com", []string{"example.com"}))
	assert.False(t, DomainAllowed("example.com.evil.net", []string{"example.com"}))
	assert.False(t, DomainAllowed("other.org", []string{"example.com"}))
}

func TestRobotsURL(t *testing.T) {
	t.Parallel()

	u, err := url.Parse("https://example.com:8443/deep/page?x=1")
	require.NoError(t, err)
	assert.Equal(t, "https://example.com:8443/robots.txt", RobotsURL(u))
}
