// Package urlutil implements URL normalization, validation and safety checks.
//
// # Normalization rules
//
// Normalization produces a canonical string for a URL so that two spellings of
// the same resource collapse to a single deduplication key. The rules are:
//
//  1. Surrounding whitespace is trimmed.
//  2. The scheme and host are lowercased; a trailing dot on the host is removed.
//  3. Only http and https are accepted; every other scheme is rejected.
//  4. The default port is dropped (:80 for http, :443 for https).
//  5. The fragment is removed (#section is not a separate server resource).
//  6. Dot segments are resolved (/a/./b/../c -> /a/c).
//  7. An empty path becomes "/"; a trailing slash is removed from every other
//     path (/about/ -> /about).
//  8. Percent-encoding is canonicalised: unreserved characters are decoded and
//     the remaining escape sequences are uppercased (%2f -> %2F).
//  9. Query parameters are kept, because they usually identify a distinct
//     resource. They are sorted by key (then value) so that ?b=2&a=1 and
//     ?a=1&b=2 collapse. Only well-known tracking parameters (utm_*, fbclid,
//     gclid, ...) are stripped since they never change the response body.
//  10. Userinfo is stripped: credentials are not part of the resource identity
//     and must never be persisted or logged.
//
// Deliberately NOT done: removing arbitrary query parameters, lowercasing the
// path (paths are case sensitive on most servers), following "index.html"
// conventions, or IDNA/punycode folding.
package urlutil

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"sort"
	"strings"
)

// Errors returned by Parse/Validate. They are permanent failures: retrying a
// malformed URL can never succeed.
var (
	ErrEmptyURL      = errors.New("url is empty")
	ErrNotAbsolute   = errors.New("url is not absolute")
	ErrInvalidScheme = errors.New("url scheme must be http or https")
	ErrNoHost        = errors.New("url has no host")
	ErrPrivateHost   = errors.New("url points at a private or loopback host")
	ErrTooLong       = errors.New("url is too long")
)

// MaxURLLength bounds the size of a URL we are willing to store or enqueue.
const MaxURLLength = 2048

// trackingParams are query parameters that are known to be analytics noise and
// never affect the returned document.
var trackingParams = map[string]struct{}{
	"utm_source": {}, "utm_medium": {}, "utm_campaign": {}, "utm_term": {},
	"utm_content": {}, "utm_id": {}, "utm_source_platform": {},
	"gclid": {}, "gclsrc": {}, "dclid": {}, "fbclid": {}, "msclkid": {},
	"mc_cid": {}, "mc_eid": {}, "igshid": {}, "yclid": {}, "_ga": {},
	"ref_src": {}, "ref_url": {},
}

// URL is a normalized URL together with the parts callers need most often.
type URL struct {
	// Original is the input string after trimming.
	Original string
	// Normalized is the canonical form used as the deduplication key.
	Normalized string
	// Domain is the lowercased hostname without port. It is the unit of rate
	// limiting and robots.txt scoping.
	Domain string
	// Scheme is "http" or "https".
	Scheme string
	// Parsed is the canonical parsed form.
	Parsed *url.URL
}

// Parse validates and normalizes an absolute URL.
func Parse(raw string) (*URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, ErrEmptyURL
	}
	if len(raw) > MaxURLLength {
		return nil, ErrTooLong
	}

	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	if !u.IsAbs() {
		return nil, ErrNotAbsolute
	}
	return normalize(u, raw)
}

// Resolve resolves a possibly relative reference against an absolute base URL
// and returns the normalized result.
func Resolve(base *url.URL, ref string) (*URL, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil, ErrEmptyURL
	}
	// Non-navigational references are rejected early.
	lower := strings.ToLower(ref)
	for _, prefix := range []string{"javascript:", "mailto:", "tel:", "data:", "about:", "file:", "ftp:", "#"} {
		if strings.HasPrefix(lower, prefix) {
			return nil, ErrInvalidScheme
		}
	}
	parsed, err := url.Parse(ref)
	if err != nil {
		return nil, fmt.Errorf("parse reference: %w", err)
	}
	abs := base.ResolveReference(parsed)
	if !abs.IsAbs() {
		return nil, ErrNotAbsolute
	}
	if len(abs.String()) > MaxURLLength {
		return nil, ErrTooLong
	}
	return normalize(abs, abs.String())
}

func normalize(u *url.URL, original string) (*URL, error) {
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, ErrInvalidScheme
	}
	u.Scheme = scheme
	u.Fragment = ""
	u.RawFragment = ""
	u.User = nil

	host := strings.ToLower(u.Hostname())
	host = strings.TrimSuffix(host, ".")
	if host == "" {
		return nil, ErrNoHost
	}
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") { // IPv6 literal
		u.Host = "[" + host + "]"
	} else {
		u.Host = host
	}

	setPath(u, cleanPath(normalizePercent(u.EscapedPath())))
	u.RawQuery = normalizeQuery(u.RawQuery)
	u.ForceQuery = false
	u.Opaque = ""

	normalized := u.String()
	if len(normalized) > MaxURLLength {
		return nil, ErrTooLong
	}

	return &URL{
		Original:   original,
		Normalized: normalized,
		Domain:     host,
		Scheme:     scheme,
		Parsed:     u,
	}, nil
}

func setPath(u *url.URL, escaped string) {
	decoded, err := url.PathUnescape(escaped)
	if err != nil {
		// Keep the escaped form verbatim if it cannot be decoded.
		u.Path = escaped
		u.RawPath = ""
		return
	}
	u.Path = decoded
	probe := &url.URL{Path: decoded}
	if probe.EscapedPath() == escaped {
		u.RawPath = ""
	} else {
		u.RawPath = escaped
	}
}

func cleanPath(p string) string {
	if p == "" || p == "/" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	// path.Clean resolves dot segments and drops the trailing slash.
	cleaned := path.Clean(p)
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

// normalizePercent decodes unreserved characters and uppercases the hex digits
// of the remaining escape sequences.
func normalizePercent(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '%' || i+2 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		hi, ok1 := fromHex(s[i+1])
		lo, ok2 := fromHex(s[i+2])
		if !ok1 || !ok2 {
			b.WriteByte(s[i])
			continue
		}
		c := hi<<4 | lo
		if isUnreserved(c) {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(upperHex(s[i+1]))
			b.WriteByte(upperHex(s[i+2]))
		}
		i += 2
	}
	return b.String()
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

func upperHex(c byte) byte {
	if c >= 'a' && c <= 'f' {
		return c - 'a' + 'A'
	}
	return c
}

func isUnreserved(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		c == '-' || c == '.' || c == '_' || c == '~'
}

func normalizeQuery(raw string) string {
	if raw == "" {
		return ""
	}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return raw
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		if _, drop := trackingParams[strings.ToLower(k)]; drop {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return ""
	}
	sort.Strings(keys)

	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), values[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, url.QueryEscape(k)+"="+url.QueryEscape(v))
		}
	}
	return strings.Join(parts, "&")
}

// ValidateHost rejects hosts that point at the local machine or a private
// network. It is the first line of SSRF defence; the crawler's dialer performs
// the same check on the resolved IP to defeat DNS rebinding.
func ValidateHost(host string, allowPrivate bool) error {
	if allowPrivate {
		return nil
	}
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".internal") ||
		h == "metadata.google.internal" {
		return ErrPrivateHost
	}
	if ip := net.ParseIP(strings.Trim(h, "[]")); ip != nil {
		if IsPrivateIP(ip) {
			return ErrPrivateHost
		}
	}
	return nil
}

// IsPrivateIP reports whether ip belongs to a range a crawler must not reach.
func IsPrivateIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast() ||
		ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	// 100.64.0.0/10 (carrier grade NAT) and 169.254.169.254 (cloud metadata).
	if v4 := ip.To4(); v4 != nil {
		if v4[0] == 100 && v4[1]&0xC0 == 64 {
			return true
		}
		if v4[0] == 169 && v4[1] == 254 {
			return true
		}
	}
	return false
}

// Validate applies every check the crawler requires before a fetch.
func Validate(u *URL, allowPrivate bool) error {
	if u == nil {
		return ErrEmptyURL
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return ErrInvalidScheme
	}
	if u.Domain == "" {
		return ErrNoHost
	}
	return ValidateHost(u.Domain, allowPrivate)
}

// DomainAllowed reports whether host is covered by the allow list. An empty
// allow list permits every domain. A listed domain also matches its
// subdomains, so "example.com" allows "blog.example.com".
func DomainAllowed(host string, allowed []string) bool {
	if len(allowed) == 0 {
		return true
	}
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	for _, a := range allowed {
		a = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(a, "*.")))
		a = strings.TrimSuffix(a, ".")
		if a == "" {
			continue
		}
		if h == a || strings.HasSuffix(h, "."+a) {
			return true
		}
	}
	return false
}

// RobotsURL returns the robots.txt location for a URL's origin.
func RobotsURL(u *url.URL) string {
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: "/robots.txt"}).String()
}
