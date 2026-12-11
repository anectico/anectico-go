package anectico

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

const (
	signalTraces  = "traces"
	signalMetrics = "metrics"
	signalLogs    = "logs"
)

type telemetry struct {
	cfg            *config
	tracerProvider *trace.TracerProvider
	meterProvider  *metric.MeterProvider
	loggerProvider *log.LoggerProvider
	metricExporter *periodicMetricExporter
}

func propagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
}

func newTelemetry(cfg *config, observer exportObserver) (*telemetry, error) {
	httpClient, err := otlpHTTPClient(cfg.httpClient)
	if err != nil {
		return nil, err
	}
	headers := map[string]string{"x-anectico-api-key": cfg.apiKey}
	for name, value := range sdkHeaders() {
		headers[name] = value
	}
	ctx := context.Background()
	logExporter, err := otlploghttp.New(ctx,
		otlploghttp.WithEndpointURL(cfg.endpoint+"/v1/logs"),
		otlploghttp.WithHeaders(headers),
		otlploghttp.WithHTTPClient(httpClient),
		otlploghttp.WithTimeout(cfg.exportTimeout),
		otlploghttp.WithRetry(otlploghttp.RetryConfig{
			Enabled: cfg.retryEnabled, InitialInterval: cfg.retryInitial, MaxInterval: cfg.retryMax, MaxElapsedTime: cfg.exportTimeout,
		}))
	if err != nil {
		return nil, fmt.Errorf("log exporter: %w", err)
	}
	res := telemetryResource(cfg)
	t := &telemetry{cfg: cfg}
	if cfg.tracerProvider == nil {
		if err := t.buildTraces(ctx, cfg, httpClient, headers, res, observer); err != nil {
			return nil, err
		}
	}
	if cfg.meterProvider == nil {
		if err := t.buildMetrics(ctx, cfg, httpClient, headers, res, observer); err != nil {
			return nil, err
		}
	}
	t.loggerProvider = newLoggerProvider(cfg, observeLogExporter(logExporter, observer), res)
	return t, nil
}

func newLoggerProvider(cfg *config, exporter log.Exporter, res *resource.Resource) *log.LoggerProvider {
	return log.NewLoggerProvider(
		log.WithResource(res),
		log.WithProcessor(identityLogProcessor{}),
		log.WithProcessor(log.NewBatchProcessor(exporter,
			log.WithMaxQueueSize(cfg.maxQueueSize),
			log.WithExportInterval(cfg.flushInterval),
			log.WithExportTimeout(cfg.exportTimeout),
			log.WithExportMaxBatchSize(cfg.batchSize))),
	)
}

func telemetryResource(cfg *config) *resource.Resource {
	attrs := []attribute.KeyValue{attribute.String("service.name", cfg.serviceName)}
	if cfg.release != "" {
		attrs = append(attrs, attribute.String("service.version", cfg.release))
	}
	if cfg.environment != "" {
		attrs = append(attrs, attribute.String("deployment.environment.name", cfg.environment))
	}
	keys := make([]string, 0, len(cfg.resourceAttributes))
	for key := range cfg.resourceAttributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		attrs = append(attrs, attribute.String(key, cfg.resourceAttributes[key]))
	}
	attrs = append(attrs,
		attribute.String("telemetry.sdk.name", "opentelemetry"),
		attribute.String("telemetry.sdk.language", "go"),
		attribute.String("telemetry.distro.name", sdkName),
		attribute.String("telemetry.distro.version", Version),
	)
	return resource.NewSchemaless(attrs...)
}

func (t *telemetry) flush(ctx context.Context) error {
	var errs []error
	if t.tracerProvider != nil {
		errs = append(errs, t.tracerProvider.ForceFlush(ctx))
	}
	if t.meterProvider != nil {
		errs = append(errs, t.meterProvider.ForceFlush(ctx))
	}
	if t.loggerProvider != nil {
		errs = append(errs, t.loggerProvider.ForceFlush(ctx))
	}
	return errors.Join(errs...)
}

func (t *telemetry) shutdown(ctx context.Context) error {
	var traceErr, metricErr, logErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		if t.tracerProvider == nil {
			return
		}
		if err := t.tracerProvider.ForceFlush(ctx); err != nil {
			traceErr = fmt.Errorf("traces: %w", err)
		}
		release, cancel := providerShutdownContext(ctx)
		defer cancel()
		if err := t.tracerProvider.Shutdown(release); err != nil {
			traceErr = errors.Join(traceErr, fmt.Errorf("traces: %w", err))
		}
	})
	wg.Go(func() {
		if t.meterProvider == nil {
			return
		}
		if t.metricExporter != nil {
			t.metricExporter.prepareShutdown(ctx)
		}
		if err := t.meterProvider.Shutdown(context.WithValue(ctx, metricShutdownContextKey{}, struct{}{})); err != nil {
			metricErr = fmt.Errorf("metrics: %w", err)
		}
	})
	wg.Go(func() {
		if t.loggerProvider == nil {
			return
		}
		release, cancel := providerShutdownContext(ctx)
		defer cancel()
		if err := t.loggerProvider.Shutdown(release); err != nil {
			logErr = fmt.Errorf("logs: %w", err)
		}
	})
	wg.Wait()
	return errors.Join(traceErr, metricErr, logErr)
}

const providerReleaseTimeout = time.Second

func providerShutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.WithoutCancel(ctx), providerReleaseTimeout)
}

type metricShutdownContextKey struct{}

type periodicMetricExporter struct {
	metric.Exporter
	exportTimeout time.Duration

	mu              sync.Mutex
	shutdownContext context.Context
	nextExportID    uint64
	activeExports   map[uint64]context.CancelFunc
}

func (e *periodicMetricExporter) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	if _, finalExport := ctx.Value(metricShutdownContextKey{}).(struct{}); finalExport {
		return e.Exporter.Export(ctx, data)
	}
	detached := context.WithoutCancel(ctx)
	var exportCtx context.Context
	var cancel context.CancelFunc
	if deadline, ok := ctx.Deadline(); ok {
		exportCtx, cancel = context.WithDeadline(detached, deadline)
	} else {
		exportCtx, cancel = context.WithTimeout(detached, e.exportTimeout)
	}
	id := e.track(cancel)
	defer func() {
		e.untrack(id)
		cancel()
	}()
	return e.Exporter.Export(exportCtx, data)
}

func (e *periodicMetricExporter) track(cancel context.CancelFunc) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.activeExports == nil {
		e.activeExports = map[uint64]context.CancelFunc{}
	}
	e.nextExportID++
	e.activeExports[e.nextExportID] = cancel
	if e.shutdownContext != nil {
		context.AfterFunc(e.shutdownContext, cancel)
	}
	return e.nextExportID
}

func (e *periodicMetricExporter) untrack(id uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.activeExports, id)
}

func (e *periodicMetricExporter) prepareShutdown(ctx context.Context) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.shutdownContext = ctx
	for _, cancel := range e.activeExports {
		context.AfterFunc(ctx, cancel)
	}
}

type retryableNetworkTransport struct {
	base http.RoundTripper
}

func (t *retryableNetworkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err == nil || !isRetryableNetworkError(err) {
		return resp, err
	}
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Status:     "503 Service Unavailable",
		Header:     make(http.Header),
		Body:       http.NoBody,
		Request:    req,
	}, nil
}

func isRetryableNetworkError(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ETIMEDOUT) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}

func otlpHTTPClient(custom *http.Client) (*http.Client, error) {
	var base http.RoundTripper
	if custom != nil && custom.Transport != nil {
		base = custom.Transport
	} else {
		defaultTransport, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, errors.New("default HTTP transport has an unexpected type")
		}
		base = defaultTransport.Clone()
	}
	client := &http.Client{Transport: &retryableNetworkTransport{base: base}}
	return withoutRedirects(client), nil
}

func (t *telemetry) buildTraces(ctx context.Context, cfg *config, httpClient *http.Client, headers map[string]string, res *resource.Resource, observer exportObserver) error {
	traceExporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(cfg.endpoint+"/v1/traces"),
		otlptracehttp.WithHeaders(headers),
		otlptracehttp.WithHTTPClient(httpClient),
		otlptracehttp.WithTimeout(cfg.exportTimeout),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{
			Enabled: cfg.retryEnabled, InitialInterval: cfg.retryInitial, MaxInterval: cfg.retryMax, MaxElapsedTime: cfg.exportTimeout,
		}))
	if err != nil {
		return fmt.Errorf("trace exporter: %w", err)
	}
	t.tracerProvider = trace.NewTracerProvider(
		trace.WithSampler(newTraceSampler(cfg.tracesSampleRate)),
		trace.WithResource(res),
		trace.WithSpanProcessor(identitySpanProcessor{}),
		trace.WithSpanProcessor(trace.NewBatchSpanProcessor(observeSpanExporter(traceExporter, observer),
			trace.WithBatchTimeout(cfg.flushInterval),
			trace.WithMaxExportBatchSize(cfg.batchSize),
			trace.WithMaxQueueSize(cfg.maxQueueSize),
			trace.WithExportTimeout(cfg.exportTimeout))),
	)
	return nil
}

func (t *telemetry) buildMetrics(ctx context.Context, cfg *config, httpClient *http.Client, headers map[string]string, res *resource.Resource, observer exportObserver) error {
	metricExporter, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpointURL(cfg.endpoint+"/v1/metrics"),
		otlpmetrichttp.WithHeaders(headers),
		otlpmetrichttp.WithHTTPClient(httpClient),
		otlpmetrichttp.WithTimeout(cfg.exportTimeout),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{
			Enabled: cfg.retryEnabled, InitialInterval: cfg.retryInitial, MaxInterval: cfg.retryMax, MaxElapsedTime: cfg.exportTimeout,
		}))
	if err != nil {
		return fmt.Errorf("metric exporter: %w", err)
	}
	t.metricExporter = &periodicMetricExporter{
		Exporter:      observeMetricExporter(metricExporter, observer),
		exportTimeout: cfg.exportTimeout,
	}
	t.meterProvider = metric.NewMeterProvider(
		metric.WithResource(res),
		metric.WithReader(metric.NewPeriodicReader(t.metricExporter,
			metric.WithInterval(cfg.flushInterval),
			metric.WithTimeout(cfg.exportTimeout))),
	)
	return nil
}
