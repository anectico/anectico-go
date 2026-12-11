package anectico

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

var (
	ErrInvalidConfig      = errors.New("anectico: invalid configuration")
	ErrInvalidArgument    = errors.New("anectico: invalid argument")
	ErrDistinctIDRequired = errors.New("anectico: a distinct id is required (ContextWithDistinctID or WithDistinctID)")
	ErrNotConfigured      = errors.New("anectico: the key this call needs is not configured")
	ErrShutdown           = errors.New("anectico: the client is shut down")
	ErrRetryPending       = errors.New("anectico: delivery is waiting to retry buffered events")
	ErrDropped            = errors.New("anectico: events were permanently rejected and dropped")
)

type FlushResult struct {
	Accepted int
	Dropped  int
	Pending  int
}

type Stats struct {
	EventsRecorded    int64
	EventsDelivered   int64
	EventsDropped     int64
	EventsPending     int64
	CrawlersObserved  int64
	CrawlersDelivered int64
	CrawlersDropped   int64
	ErrorsCaptured    int64
	ExportFailures    int64
	SpansDropped      int64
	MetricsDropped    int64
	LogsDropped       int64
	LastExportError   error
}

type Client struct {
	cfg         *config
	diagnostics *slog.Logger

	telemetry      *telemetry
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	tracer         trace.Tracer
	logger         *slog.Logger

	analytics *analyticsQueue
	crawlers  *crawlerReporter
	flags     *Flags

	breadcrumbs *breadcrumbBuffer

	errorsCaptured atomic.Int64
	exportFailures atomic.Int64
	spansDropped   atomic.Int64
	metricsDropped atomic.Int64
	logsDropped    atomic.Int64
	lastExportMu   sync.Mutex
	lastExportErr  error

	crawlerOnce  sync.Once
	crawlerMu    sync.Mutex
	shutdown     atomic.Bool
	shutdownMu   sync.Mutex
	shutdownErr  error
	shutdownDone chan struct{}
}

func New(opts ...Option) (*Client, error) {
	cfg, err := newConfig(opts)
	if err != nil {
		return nil, err
	}
	c := &Client{cfg: cfg, breadcrumbs: newBreadcrumbBuffer()}
	c.diagnostics = diagnosticLogger(cfg)
	c.tracer = tracenoop.NewTracerProvider().Tracer(cfg.serviceName)
	c.logger = slog.New(discardHandler{})
	c.tracerProvider, c.meterProvider = cfg.tracerProvider, cfg.meterProvider
	if cfg.apiKey != "" {
		t, err := newTelemetry(cfg, c)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		c.telemetry = t
		if t.tracerProvider != nil {
			c.tracerProvider = t.tracerProvider
		}
		if t.meterProvider != nil {
			c.meterProvider = t.meterProvider
		}
		c.logger = slog.New(newOtelLogHandler(t.loggerProvider.Logger(cfg.serviceName, otellog.WithInstrumentationVersion(Version)), slog.LevelInfo))
	}
	if c.tracerProvider != nil {
		c.tracer = c.tracerProvider.Tracer(cfg.serviceName, trace.WithInstrumentationVersion(Version))
	}
	if cfg.captureAPIKey != "" {
		queue, err := newAnalyticsQueue(analyticsConfig{
			Endpoint:        cfg.endpoint,
			APIKey:          cfg.captureAPIKey,
			FlushAt:         cfg.analyticsFlushAt,
			Interval:        cfg.flushInterval,
			HTTPClient:      cfg.httpClient,
			Logger:          c.diagnostics,
			OnDeliveryError: cfg.onDeliveryError,
			OnEventOutcome:  cfg.onEventOutcome,
			Release:         cfg.release,
			Environment:     cfg.environment,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		c.analytics = queue
	}
	c.flags = newFlags(c)
	return c, nil
}

func (c *Client) Flush(ctx context.Context) (FlushResult, error) {
	if c.shutdown.Load() {
		return FlushResult{}, ErrShutdown
	}
	return c.flush(ctx)
}

func (c *Client) flush(ctx context.Context) (FlushResult, error) {
	var result FlushResult
	var errs []error
	if c.analytics != nil {
		before := c.analytics.Stats()
		err := c.analytics.Flush(ctx)
		after := c.analytics.Stats()
		result.Accepted = after.Delivered - before.Delivered
		result.Dropped = after.Dropped - before.Dropped
		result.Pending = after.Queued
		errs = append(errs, err)
	}
	if reporter := c.currentCrawlerReporter(); reporter != nil {
		errs = append(errs, reporter.Flush(ctx))
	}
	if c.telemetry != nil {
		errs = append(errs, c.telemetry.flush(ctx))
	}
	return result, errors.Join(errs...)
}

func (c *Client) Shutdown(ctx context.Context) error {
	c.shutdownMu.Lock()
	if done := c.shutdownDone; done != nil {
		c.shutdownMu.Unlock()
		select {
		case <-done:
			return c.shutdownErr
		default:
		}
		select {
		case <-done:
			return c.shutdownErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.shutdownDone = make(chan struct{})
	c.shutdown.Store(true)
	c.shutdownMu.Unlock()
	var errs []error
	if c.analytics != nil {
		errs = append(errs, c.analytics.Shutdown(ctx))
	}
	if reporter := c.currentCrawlerReporter(); reporter != nil {
		errs = append(errs, reporter.Close(ctx))
	}
	if c.telemetry != nil {
		errs = append(errs, c.telemetry.shutdown(ctx))
	}
	c.shutdownErr = errors.Join(errs...)
	close(c.shutdownDone)
	return c.shutdownErr
}

func (c *Client) Logger() *slog.Logger { return c.logger }

func (c *Client) Stats() Stats {
	stats := Stats{
		ErrorsCaptured: c.errorsCaptured.Load(),
		ExportFailures: c.exportFailures.Load(),
		SpansDropped:   c.spansDropped.Load(),
		MetricsDropped: c.metricsDropped.Load(),
		LogsDropped:    c.logsDropped.Load(),
	}
	c.lastExportMu.Lock()
	stats.LastExportError = c.lastExportErr
	c.lastExportMu.Unlock()
	if c.analytics != nil {
		counts := c.analytics.Stats()
		stats.EventsRecorded = int64(counts.Recorded)
		stats.EventsDelivered = int64(counts.Delivered)
		stats.EventsDropped = int64(counts.Dropped)
		stats.EventsPending = int64(counts.Queued)
	}
	if reporter := c.currentCrawlerReporter(); reporter != nil {
		crawler := reporter.Stats()
		stats.CrawlersObserved = int64(crawler.Observed)
		stats.CrawlersDelivered = int64(crawler.Delivered)
		stats.CrawlersDropped = int64(crawler.Dropped)
	}
	return stats
}

func (c *Client) exportSucceeded(string, int) {}

func (c *Client) exportFailed(signal string, items int, err error) {
	c.exportFailures.Add(1)
	switch signal {
	case signalTraces:
		c.spansDropped.Add(int64(items))
	case signalMetrics:
		c.metricsDropped.Add(int64(items))
	case signalLogs:
		c.logsDropped.Add(int64(items))
	}
	c.lastExportMu.Lock()
	c.lastExportErr = fmt.Errorf("%s export failed: %w", signal, err)
	c.lastExportMu.Unlock()
}

func (c *Client) telemetryRunning() bool {
	return c.tracerProvider != nil && !c.shutdown.Load()
}

type discardHandler struct{}

func (discardHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (discardHandler) Handle(context.Context, slog.Record) error { return nil }
func (h discardHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h discardHandler) WithGroup(string) slog.Handler           { return h }

func diagnosticLogger(cfg *config) *slog.Logger {
	if cfg.logLevel == LogLevelOff {
		return slog.New(discardHandler{})
	}
	return slog.New(levelHandler{Handler: cfg.logger.Handler(), level: cfg.slogLevel()})
}

type levelHandler struct {
	slog.Handler
	level slog.Level
}

func (h levelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.level && h.Handler.Enabled(ctx, level)
}

func (h levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelHandler{Handler: h.Handler.WithAttrs(attrs), level: h.level}
}

func (h levelHandler) WithGroup(name string) slog.Handler {
	return levelHandler{Handler: h.Handler.WithGroup(name), level: h.level}
}

func (c *Client) currentCrawlerReporter() *crawlerReporter {
	c.crawlerMu.Lock()
	defer c.crawlerMu.Unlock()
	return c.crawlers
}

func (c *Client) startCrawlerReporter() *crawlerReporter {
	if c.analytics != nil && !c.shutdown.Load() {
		c.crawlerOnce.Do(func() {
			reporter, err := newCrawlerReporter(crawlerReporterConfig{
				Endpoint:      c.cfg.endpoint,
				APIKey:        c.cfg.captureAPIKey,
				ClientAddress: c.cfg.clientAddress,
				IsCrawler:     c.cfg.isCrawler,
				FlushInterval: c.cfg.flushInterval,
				HTTPClient:    c.cfg.httpClient,
			})
			if err != nil {
				c.diagnostics.Warn("anectico: crawler reporting unavailable", "error", err.Error())
				return
			}
			c.crawlerMu.Lock()
			c.crawlers = reporter
			c.crawlerMu.Unlock()
		})
	}
	return c.currentCrawlerReporter()
}

func (c *Client) CrawlerMiddleware(next http.Handler) http.Handler {
	reporter := c.startCrawlerReporter()
	if reporter == nil {
		return next
	}
	return reporter.Middleware(next)
}
