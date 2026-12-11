package anectico

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

var crawlerHint = regexp.MustCompile(`(?i)bot\b|bot/|crawl|spider|-user/|fetcher|externalagent|ccbot|slurp`)

const (
	crawlerRequestEvent      = "$crawler_request"
	crawlerDistinctID        = "$crawler"
	maxCrawlerPathBytes      = 2048
	maxCrawlerUserAgentBytes = 1024
	defaultCrawlerMaxQueued  = 1000
	crawlerDailyCeiling      = "CRAWLER_DAILY_CEILING"
)

type CrawlerRequest struct {
	UserAgent string
	Request   *http.Request
}

func defaultCrawlerDetector(req CrawlerRequest) bool {
	return crawlerHint.MatchString(req.UserAgent)
}

type crawlerReporterConfig struct {
	Endpoint      string
	APIKey        string
	ClientAddress func(r *http.Request) string
	IsCrawler     func(CrawlerRequest) bool
	FlushInterval time.Duration
	MaxQueued     int
	HTTPClient    *http.Client
	Random        func() float64
}

type crawlerReporterStats struct {
	Observed  int
	Delivered int
	Dropped   int
}

type crawlerReporter struct {
	target        string
	apiKey        string
	client        *http.Client
	clientAddress func(*http.Request) string
	isCrawler     func(CrawlerRequest) bool
	maxQueued     int
	random        func() float64

	mu       sync.Mutex
	queue    []analyticsEvent
	stats    crawlerReporterStats
	closed   bool
	failures int
	retryAt  time.Time

	inFlight  sync.WaitGroup
	flushMu   contextMutex
	kick      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func newCrawlerReporter(cfg crawlerReporterConfig) (*crawlerReporter, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("crawler reporter endpoint is required")
	}
	if err := validateBaseEndpoint(cfg.Endpoint); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("a server capture key is required")
	}
	if cfg.MaxQueued < 0 || cfg.FlushInterval < 0 {
		return nil, errors.New("crawler reporter MaxQueued and FlushInterval must be non-negative")
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultAnalyticsHTTPTimeout}
	}
	r := &crawlerReporter{
		target:        strings.TrimRight(cfg.Endpoint, "/") + analyticsCapturePath,
		apiKey:        cfg.APIKey,
		client:        withoutRedirects(client),
		clientAddress: cfg.ClientAddress,
		isCrawler:     cfg.IsCrawler,
		maxQueued:     cfg.MaxQueued,
		random:        cfg.Random,
		kick:          make(chan struct{}, 1),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
	}
	if r.clientAddress == nil {
		r.clientAddress = remoteHost
	}
	if r.isCrawler == nil {
		r.isCrawler = defaultCrawlerDetector
	}
	if r.maxQueued == 0 {
		r.maxQueued = defaultCrawlerMaxQueued
	}
	if r.random == nil {
		r.random = uniformJitter
	}
	interval := cfg.FlushInterval
	if interval == 0 {
		interval = defaultAnalyticsInterval
	}
	go r.run(interval)
	return r, nil
}

func (r *crawlerReporter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		userAgent := req.Header.Get("User-Agent")
		if !r.observe(req, userAgent) {
			next.ServeHTTP(w, req)
			return
		}
		defer r.inFlight.Done()
		at := time.Now().UTC()
		path, host := crawlerRequestPath(req), crawlerRequestHost(req.Host)
		recorder := &crawlerResponseWriter{ResponseWriter: w}
		next.ServeHTTP(recorder, req)
		r.record(req, recorder.statusCode(), userAgent, path, host, at)
	})
}

func (r *crawlerReporter) observe(req *http.Request, userAgent string) (crawler bool) {
	if userAgent == "" {
		return false
	}
	defer func() {
		if recover() != nil {
			crawler = false
		}
	}()
	if !r.isCrawler(CrawlerRequest{UserAgent: userAgent, Request: req}) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.inFlight.Add(1)
	r.stats.Observed++
	return true
}

func (r *crawlerReporter) record(req *http.Request, status int, userAgent, path, host string, at time.Time) {
	if host == "" {
		r.mu.Lock()
		r.stats.Dropped++
		r.mu.Unlock()
		return
	}
	properties := map[string]any{
		"$path":       path,
		"$host":       host,
		"$method":     strings.ToUpper(cmp.Or(req.Method, http.MethodGet)),
		"$status":     status,
		"$user_agent": truncateUTF8(strings.ToValidUTF8(userAgent, string(utf8.RuneError)), maxCrawlerUserAgentBytes),
	}
	if address := r.safeClientAddress(req); address != "" {
		properties["$client_ip"] = address
	}
	event := analyticsEvent{
		Event:      crawlerRequestEvent,
		DistinctID: crawlerDistinctID,
		MessageID:  uuid.NewString(),
		Timestamp:  at.Format(time.RFC3339Nano),
		Properties: properties,
	}
	r.mu.Lock()
	if len(r.queue) >= r.maxQueued {
		r.stats.Dropped++
		r.mu.Unlock()
		return
	}
	r.queue = append(r.queue, event)
	full := len(r.queue) >= maxAnalyticsBatch
	r.mu.Unlock()
	if full {
		select {
		case r.kick <- struct{}{}:
		default:
		}
	}
}

func (r *crawlerReporter) safeClientAddress(req *http.Request) (address string) {
	defer func() {
		if recover() != nil {
			address = ""
		}
	}()
	return r.clientAddress(req)
}

func (r *crawlerReporter) run(interval time.Duration) {
	defer close(r.done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var retry <-chan time.Time
	for {
		select {
		case <-r.stop:
			r.inFlight.Wait()
			return
		case <-ticker.C:
		case <-r.kick:
		case <-retry:
		}
		if wait := r.retryWait(); wait > 0 {
			retry = time.After(wait)
			continue
		}
		_ = r.Flush(context.Background())
		retry = nil
		if wait := r.retryWait(); wait > 0 {
			retry = time.After(wait)
		}
	}
}

func (r *crawlerReporter) Flush(ctx context.Context) error {
	if err := r.flushMu.Lock(ctx); err != nil {
		return err
	}
	defer r.flushMu.Unlock()
	for {
		r.mu.Lock()
		n := min(len(r.queue), maxAnalyticsBatch)
		batch := append([]analyticsEvent(nil), r.queue[:n]...)
		r.queue = r.queue[n:]
		r.mu.Unlock()
		if n == 0 {
			return nil
		}
		if err := r.send(ctx, batch); err != nil {
			return err
		}
	}
}

func (r *crawlerReporter) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		close(r.stop)
	})
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return r.Flush(ctx)
}

func (r *crawlerReporter) Stats() crawlerReporterStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

func (r *crawlerReporter) send(ctx context.Context, batch []analyticsEvent) error {
	body, err := json.Marshal(map[string]any{"events": batch})
	if err != nil {
		r.drop(len(batch))
		return fmt.Errorf("marshal crawler requests: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.target, bytes.NewReader(body))
	if err != nil {
		r.drop(len(batch))
		return fmt.Errorf("build crawler report: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", r.apiKey)
	setSDKHeaders(req.Header)
	resp, err := r.client.Do(req)
	if err != nil {
		r.retryLater(batch, 0)
		return errors.New("send crawler requests: " + strings.ReplaceAll(err.Error(), r.apiKey, "[redacted]"))
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.Header.Get("X-Anectico-Refusal-Reason") == crawlerDailyCeiling:
		r.drop(len(batch))
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		r.retryLater(batch, parseRetryAfterDuration(resp.Header.Get("Retry-After")))
		return fmt.Errorf("crawler report answered HTTP %d; kept for retry", resp.StatusCode)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		r.drop(len(batch))
		return nil
	}
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAnalyticsResponse+1))
	if readErr != nil || len(raw) > maxAnalyticsResponse {
		r.retryLater(batch, 0)
		return errors.New("crawler report acknowledgement unreadable; kept for retry")
	}
	receipt, err := decodeCaptureReceipt(raw, resp.StatusCode, batch)
	if err != nil {
		r.retryLater(batch, 0)
		return fmt.Errorf("%w; kept for retry", err)
	}
	r.mu.Lock()
	r.stats.Delivered += receipt.delivered
	r.stats.Dropped += len(receipt.rejected)
	settled := len(receipt.retryIndices) == 0
	if settled {
		r.failures = 0
	}
	r.mu.Unlock()
	if settled {
		return nil
	}
	retry := make([]analyticsEvent, 0, len(receipt.retryIndices))
	for _, index := range receipt.retryIndices {
		retry = append(retry, batch[index])
	}
	r.retryLater(retry, 0)
	return errors.New("crawler report not confirmed; kept for retry")
}

func (r *crawlerReporter) drop(n int) {
	r.mu.Lock()
	r.stats.Dropped += n
	r.mu.Unlock()
}

func (r *crawlerReporter) retryLater(batch []analyticsEvent, hint time.Duration) {
	r.requeue(batch)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures++
	r.retryAt = time.Now().Add(captureRetryDelay(r.failures, hint, r.random()))
}

func (r *crawlerReporter) retryWait() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.retryAt.IsZero() {
		return 0
	}
	return time.Until(r.retryAt)
}

func (r *crawlerReporter) requeue(batch []analyticsEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	room := max(0, r.maxQueued-len(r.queue))
	if len(batch) > room {
		r.stats.Dropped += len(batch) - room
		batch = batch[:room]
	}
	r.queue = append(append(make([]analyticsEvent, 0, len(batch)+len(r.queue)), batch...), r.queue...)
}

type crawlerResponseWriter struct {
	http.ResponseWriter
	status int
}

func (w *crawlerResponseWriter) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *crawlerResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

func (w *crawlerResponseWriter) Flush() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *crawlerResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil && w.status == 0 {
		w.status = http.StatusSwitchingProtocols
	}
	return conn, rw, err
}

func (w *crawlerResponseWriter) Push(target string, opts *http.PushOptions) error {
	if pusher, ok := w.ResponseWriter.(http.Pusher); ok {
		return pusher.Push(target, opts)
	}
	return http.ErrNotSupported
}

func (w *crawlerResponseWriter) ReadFrom(src io.Reader) (int64, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return io.Copy(w.ResponseWriter, src)
}

func (w *crawlerResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *crawlerResponseWriter) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

func crawlerRequestPath(req *http.Request) string {
	path := req.RequestURI
	if !strings.HasPrefix(path, "/") {
		path = req.URL.EscapedPath()
	}
	if i := strings.IndexAny(path, "?#"); i >= 0 {
		path = path[:i]
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return truncateUTF8(strings.ToValidUTF8(path, string(utf8.RuneError)), maxCrawlerPathBytes)
}

func crawlerRequestHost(raw string) string {
	raw = strings.ToLower(raw)
	if raw == "" || strings.HasPrefix(raw, "[") {
		return ""
	}
	host, _, _ := strings.Cut(raw, ":")
	return host
}

func remoteHost(req *http.Request) string {
	if host, _, err := net.SplitHostPort(req.RemoteAddr); err == nil {
		return host
	}
	return req.RemoteAddr
}

func truncateUTF8(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}
