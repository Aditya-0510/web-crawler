// Package crawler contains the fetch/extract pipeline and the Kafka worker that
// drives it.
package crawler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/saditya/distributed-crawler/internal/config"
	"github.com/saditya/distributed-crawler/internal/metrics"
	"github.com/saditya/distributed-crawler/internal/urlutil"
)

// Fetch errors. Permanent ones must never be retried.
var (
	ErrUnsupportedContent = errors.New("unsupported content type")
	ErrResponseTooLarge   = errors.New("response exceeds maximum size")
	ErrTooManyRedirects   = errors.New("too many redirects")
	ErrBlockedHost        = errors.New("host is blocked by the SSRF policy")
)

// StatusError reports a non-2xx HTTP response.
type StatusError struct {
	Code int
}

func (e *StatusError) Error() string { return fmt.Sprintf("http status %d", e.Code) }

// Response is a downloaded document.
type Response struct {
	StatusCode  int
	ContentType string
	FinalURL    *url.URL
	Body        []byte
	Elapsed     time.Duration
}

// htmlContentTypes are the only media types the crawler will parse.
var htmlContentTypes = []string{"text/html", "application/xhtml+xml"}

// NewHTTPClient builds the shared HTTP client used for pages and robots.txt.
// It enforces the crawler's safety policy: bounded redirects, request timeouts
// and a dialer that refuses to connect to private or loopback addresses unless
// explicitly allowed (needed for the bundled test site in Docker).
func NewHTTPClient(cfg config.Crawler) *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           guardedDialContext(dialer, cfg.AllowPrivateHosts),
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 2 * time.Second,
		ResponseHeaderTimeout: cfg.RequestTimeout,
		DisableCompression:    false,
		ForceAttemptHTTP2:     true,
	}

	return &http.Client{
		Transport: transport,
		Timeout:   cfg.RequestTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= cfg.MaxRedirects {
				return ErrTooManyRedirects
			}
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
				return urlutil.ErrInvalidScheme
			}
			return urlutil.ValidateHost(req.URL.Hostname(), cfg.AllowPrivateHosts)
		},
	}
}

// guardedDialContext resolves the target and checks every candidate IP before
// connecting. Doing the check here (rather than only on the hostname) defeats
// DNS rebinding, where a public name resolves to 127.0.0.1.
func guardedDialContext(dialer *net.Dialer, allowPrivate bool) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if allowPrivate {
			return dialer.DialContext(ctx, network, addr)
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("split host port %q: %w", addr, err)
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("resolve %s: %w", host, err)
		}
		var lastErr error
		for _, ip := range ips {
			if urlutil.IsPrivateIP(ip.IP) {
				lastErr = fmt.Errorf("%w: %s resolves to %s", ErrBlockedHost, host, ip.IP)
				continue
			}
			conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
			if err == nil {
				return conn, nil
			}
			lastErr = err
		}
		if lastErr == nil {
			lastErr = fmt.Errorf("%w: %s has no usable address", ErrBlockedHost, host)
		}
		return nil, lastErr
	}
}

// Fetcher downloads pages within the configured safety limits.
type Fetcher struct {
	client    *http.Client
	userAgent string
	maxSize   int64
}

// NewFetcher builds a fetcher around a configured HTTP client.
func NewFetcher(client *http.Client, cfg config.Crawler) *Fetcher {
	return &Fetcher{client: client, userAgent: cfg.UserAgent, maxSize: cfg.MaxResponseSize}
}

// Fetch downloads u, refusing anything that is not HTML or that exceeds the
// configured response-size limit.
func (f *Fetcher) Fetch(ctx context.Context, u *url.URL) (*Response, error) {
	start := time.Now()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("User-Agent", f.userAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml;q=0.9,*/*;q=0.1")
	req.Header.Set("Accept-Language", "en;q=0.9,*;q=0.5")

	resp, err := f.client.Do(req)
	if err != nil {
		metrics.HTTPRequestErrors.WithLabelValues(errorReason(err)).Inc()
		return nil, fmt.Errorf("fetch %s: %w", u.String(), err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8192))
		_ = resp.Body.Close()
	}()

	metrics.HTTPRequestsTotal.WithLabelValues(metrics.StatusClass(resp.StatusCode)).Inc()

	contentType := resp.Header.Get("Content-Type")
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &Response{StatusCode: resp.StatusCode, ContentType: contentType, FinalURL: resp.Request.URL},
			&StatusError{Code: resp.StatusCode}
	}
	if !isHTML(contentType) {
		return &Response{StatusCode: resp.StatusCode, ContentType: contentType, FinalURL: resp.Request.URL},
			fmt.Errorf("%w: %q", ErrUnsupportedContent, contentType)
	}
	if resp.ContentLength > f.maxSize {
		return &Response{StatusCode: resp.StatusCode, ContentType: contentType, FinalURL: resp.Request.URL},
			fmt.Errorf("%w: %d bytes", ErrResponseTooLarge, resp.ContentLength)
	}

	// Read one byte past the limit so oversized bodies are detected rather
	// than silently truncated.
	body, err := io.ReadAll(io.LimitReader(resp.Body, f.maxSize+1))
	if err != nil {
		metrics.HTTPRequestErrors.WithLabelValues("read_body").Inc()
		return nil, fmt.Errorf("read body of %s: %w", u.String(), err)
	}
	if int64(len(body)) > f.maxSize {
		return &Response{StatusCode: resp.StatusCode, ContentType: contentType, FinalURL: resp.Request.URL},
			fmt.Errorf("%w: over %d bytes", ErrResponseTooLarge, f.maxSize)
	}

	return &Response{
		StatusCode:  resp.StatusCode,
		ContentType: contentType,
		FinalURL:    resp.Request.URL,
		Body:        body,
		Elapsed:     time.Since(start),
	}, nil
}

func isHTML(contentType string) bool {
	media := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	if media == "" {
		// Servers that omit Content-Type are given the benefit of the doubt;
		// the HTML parser rejects non-markup anyway.
		return true
	}
	for _, t := range htmlContentTypes {
		if media == t {
			return true
		}
	}
	return false
}

func errorReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, ErrBlockedHost):
		return "blocked_host"
	case errors.Is(err, ErrTooManyRedirects):
		return "too_many_redirects"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "dns"
	}
	return "network"
}
