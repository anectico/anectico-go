package anecticogin

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	anectico "go.anectico.com/sdk"
	"go.anectico.com/sdk/instrumentation/gin/internal/httpattrs"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func Middleware(client *anectico.Client, options ...Option) gin.HandlerFunc {
	opts := newConfig(options)
	if opts.SpanNameFormatter == nil {
		opts.SpanNameFormatter = defaultSpanName
	}

	sensitiveHeaders := make(map[string]bool)
	for _, header := range opts.SensitiveHeaders {
		sensitiveHeaders[strings.ToLower(header)] = true
	}

	for _, header := range []string{
		"authorization", "cookie", "set-cookie", "x-api-key", "x-anectico-api-key",
		"baggage", "traceparent", "tracestate",
	} {
		sensitiveHeaders[header] = true
	}

	return func(c *gin.Context) {
		if opts.skip(c) {
			c.Next()
			return
		}

		start := time.Now()

		spanName := opts.SpanNameFormatter(c)

		ctx := anecticootel.Propagator().Extract(
			c.Request.Context(),
			propagation.HeaderCarrier(c.Request.Header),
		)

		if opts.TrustIncomingIdentity {
			ctx = anectico.AdoptDistinctIDFromBaggage(ctx)
		} else {
			ctx = anectico.DiscardDistinctIDFromBaggage(ctx)
		}
		ctx = anectico.ContextWithBreadcrumbs(ctx)

		ctx, span := anecticootel.Tracer(client).Start(ctx, spanName,
			trace.WithSpanKind(trace.SpanKindServer),
		)
		defer safeEndSpan(span)

		httpattrs.Set(span,
			attribute.String("http.request.method", c.Request.Method),
			attribute.String("http.route", c.FullPath()),
			attribute.String("url.full", httpattrs.SanitizeURL(c.Request.URL.String())),
			attribute.String("url.path", c.Request.URL.Path),
			attribute.String("url.scheme", c.Request.URL.Scheme),
			attribute.String("server.address", c.Request.Host),
			attribute.String("user_agent.original", c.Request.UserAgent()),
		)
		if opts.ClientIP {
			httpattrs.Set(span, attribute.String("client.address", c.ClientIP()))
		}

		captureRequestHeaders(span, c.Request.Header, opts.CaptureHeaders, sensitiveHeaders)

		if requestID := c.Request.Header.Get("X-Request-ID"); requestID != "" {
			httpattrs.Set(span, attribute.String("http.request_id", requestID))
		}

		if opts.CustomAttributes != nil {
			customAttrs := opts.CustomAttributes(c)
			httpattrs.Set(span, customAttrs...)
		}

		c.Request = c.Request.WithContext(ctx)

		panicState := &panicCaptureState{}
		c.Writer = &recoveryObservingWriter{
			ResponseWriter: c.Writer,
			onRecovery: func(statusCode int, stackTrace []uintptr) {
				panicState.capture(
					requestContext(ctx, c),
					client,
					span,
					c,
					recoveredPanicError{observedByGin: true},
					statusCode,
					stackTrace,
				)
			},
		}

		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}

			statusCode := c.Writer.Status()
			if statusCode < http.StatusInternalServerError {
				statusCode = http.StatusInternalServerError
			}

			safeFinalizePanicSpan(span, c, start, statusCode)
			panicState.capture(
				requestContext(ctx, c),
				client,
				span,
				c,
				recoveredPanicError{value: recovered},
				statusCode,
				captureCallers(3),
			)

			panic(recovered)
		}()

		c.Next()

		duration := time.Since(start)

		statusCode := c.Writer.Status()

		httpattrs.Set(span,
			attribute.Int("http.response.status_code", statusCode),
			attribute.Int("http.response_content_length", c.Writer.Size()),
			attribute.Int64("http.duration_ms", duration.Milliseconds()),
		)

		if panicState.captured {
			span.SetStatus(codes.Error, "Panic recovered")
		} else {
			setSpanStatus(span, statusCode)
		}

		if !panicState.captured {
			captureGinErrors(requestContext(ctx, c), client, span, c, statusCode)
		}
		captureRouteParams(span, c)
		captureQueryParams(span, c)
	}
}

type recoveredPanicError struct {
	value         any
	observedByGin bool
}

func (e recoveredPanicError) Error() string {
	if e.observedByGin {
		return "panic recovered by Gin (panic value unavailable)"
	}
	return fmt.Sprintf("panic: %v", e.value)
}

func (e recoveredPanicError) ExceptionType() string {
	if e.observedByGin {
		return fmt.Sprintf("%T", e)
	}
	return fmt.Sprintf("%T", e.value)
}

type panicCaptureState struct {
	captured bool
}

func (s *panicCaptureState) capture(
	ctx context.Context,
	client *anectico.Client,
	span trace.Span,
	c *gin.Context,
	err recoveredPanicError,
	statusCode int,
	stackTrace []uintptr,
) {
	if s.captured {
		return
	}
	s.captured = true

	safeSpanPanicEvent(span, err)

	errorID := safeCaptureError(ctx, client, err,
		anectico.WithTags(map[string]string{
			"http.request.method":       c.Request.Method,
			"http.route":                requestRoute(c),
			"http.response.status_code": fmt.Sprintf("%d", statusCode),
			"error.source":              "panic",
			"gin.recovered":             "true",
		}),
		anectico.WithStackTrace(stackTrace),
	)
	safeAddPanicErrorID(span, errorID)
}

type recoveryObservingWriter struct {
	gin.ResponseWriter
	onRecovery func(statusCode int, stackTrace []uintptr)
}

func (w *recoveryObservingWriter) WriteHeader(code int) {
	w.observeRecovery(code)
	w.ResponseWriter.WriteHeader(code)
}

func (w *recoveryObservingWriter) WriteHeaderNow() {
	w.observeRecovery(w.Status())
	w.ResponseWriter.WriteHeaderNow()
}

func (w *recoveryObservingWriter) Unwrap() http.ResponseWriter {
	if unwrapper, ok := w.ResponseWriter.(interface {
		Unwrap() http.ResponseWriter
	}); ok {
		return unwrapper.Unwrap()
	}
	return w.ResponseWriter
}

func (w *recoveryObservingWriter) observeRecovery(statusCode int) {
	stackTrace := captureCallers(3)
	if !containsGinRecovery(stackTrace) {
		return
	}
	w.onRecovery(statusCode, stackTrace)
}

func containsGinRecovery(stackTrace []uintptr) bool {
	frames := runtime.CallersFrames(stackTrace)
	for {
		frame, more := frames.Next()
		if isGinRecoveryDeferFrame(frame.Function) {
			return true
		}
		if !more {
			return false
		}
	}
}

func isGinRecoveryDeferFrame(function string) bool {
	const ginRecoveryDefer = "github.com/gin-gonic/gin.CustomRecoveryWithWriter.func1.1"
	return function == ginRecoveryDefer
}

func captureCallers(skip int) []uintptr {
	const maxFrames = 64
	stackTrace := make([]uintptr, maxFrames)
	count := runtime.Callers(skip, stackTrace)
	return stackTrace[:count]
}

func requestContext(fallback context.Context, c *gin.Context) context.Context {
	if c.Request == nil {
		return fallback
	}
	return c.Request.Context()
}

func requestRoute(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}
	if c.Request != nil && c.Request.URL != nil {
		return c.Request.URL.Path
	}
	return ""
}

func safeCaptureError(
	ctx context.Context,
	client *anectico.Client,
	err error,
	opts ...anectico.ErrorOption,
) (errorID string) {
	defer func() {
		if recover() != nil {
			errorID = ""
		}
	}()
	return client.CaptureError(ctx, err, opts...)
}

func safeSpanPanicEvent(span trace.Span, err recoveredPanicError) {
	defer suppressTelemetryPanic()
	span.SetStatus(codes.Error, "Panic recovered")
	span.AddEvent("exception", trace.WithAttributes(
		attribute.String("exception.type", err.ExceptionType()),
		attribute.String("exception.message", err.Error()),
		attribute.Bool("exception.escaped", false),
	))
}

func safeAddPanicErrorID(span trace.Span, errorID string) {
	if errorID == "" {
		return
	}
	defer suppressTelemetryPanic()
	httpattrs.Set(span,

		attribute.String("error.id", errorID),
		attribute.Bool("anectico.issue.suppressed", true),
	)
}

func safeFinalizePanicSpan(span trace.Span, c *gin.Context, start time.Time, statusCode int) {
	defer suppressTelemetryPanic()
	httpattrs.Set(span,
		attribute.Int("http.response.status_code", statusCode),
		attribute.Int("http.response_content_length", c.Writer.Size()),
		attribute.Int64("http.duration_ms", time.Since(start).Milliseconds()),
	)
	span.SetStatus(codes.Error, "Panic recovered")
	captureRouteParams(span, c)
	captureQueryParams(span, c)
}

func safeEndSpan(span trace.Span) {
	defer suppressTelemetryPanic()
	span.End()
}

func suppressTelemetryPanic() {
	recovered := recover()
	if recovered == nil {
		return
	}
}

func captureRequestHeaders(span trace.Span, header http.Header, captureHeaders []string, sensitiveHeaders map[string]bool) {
	for _, name := range captureHeaders {
		value := header.Get(name)
		if value == "" {
			continue
		}
		if sensitiveHeaders[strings.ToLower(name)] {
			value = "[REDACTED]"
		}
		httpattrs.Set(span, attribute.String("http.request.header."+name, value))
	}
}

func captureGinErrors(ctx context.Context, client *anectico.Client, span trace.Span, c *gin.Context, statusCode int) {
	if len(c.Errors) == 0 {
		return
	}

	span.SetStatus(codes.Error, "Request failed with errors")

	for _, ginErr := range c.Errors {
		errorID := client.CaptureError(ctx, ginErr.Err,
			anectico.WithTags(map[string]string{
				"http.request.method":       c.Request.Method,
				"http.route":                c.FullPath(),
				"http.response.status_code": fmt.Sprintf("%d", statusCode),
				"error.type":                fmt.Sprintf("%d", ginErr.Type),
			}),
		)

		span.AddEvent("exception", trace.WithAttributes(
			attribute.String("exception.type", fmt.Sprintf("%T", ginErr.Err)),
			attribute.String("exception.message", ginErr.Error()),
			attribute.String("error.id", errorID),
			attribute.Int64("gin.error.type", ginErrorTypeInt64(ginErr.Type)),
		))
	}
}

func ginErrorTypeInt64(t gin.ErrorType) int64 {
	if u := uint64(t); u <= math.MaxInt64 {
		return int64(u)
	}
	return math.MaxInt64
}

func captureRouteParams(span trace.Span, c *gin.Context) {
	for _, param := range c.Params {
		httpattrs.Set(span, attribute.String("http.route.param."+param.Key, param.Value))
	}
}

func captureQueryParams(span trace.Span, c *gin.Context) {
	for key := range c.Request.URL.Query() {
		if !httpattrs.IsSensitiveQueryParam(key) {
			httpattrs.Set(span, attribute.String("http.query."+key, c.Query(key)))
		}
	}
}

func defaultSpanName(c *gin.Context) string {
	route := c.FullPath()
	if route == "" {
		route = c.Request.URL.Path
	}
	return fmt.Sprintf("%s %s", c.Request.Method, route)
}

func setSpanStatus(span trace.Span, statusCode int) {
	switch {
	case statusCode >= http.StatusInternalServerError:
		span.SetStatus(codes.Error, fmt.Sprintf("HTTP %d", statusCode))
	case statusCode >= http.StatusBadRequest:

		span.SetStatus(codes.Unset, "")
	default:
		span.SetStatus(codes.Ok, "")
	}
}

type Option func(*config)

type config struct {
	TrustIncomingIdentity bool
	Skip                  func(*gin.Context) bool
	CustomAttributes      func(*gin.Context) []attribute.KeyValue
	SpanNameFormatter     func(*gin.Context) string
	CaptureHeaders        []string
	SensitiveHeaders      []string
	ClientIP              bool
}

func WithTrustIncomingIdentity() Option {
	return func(c *config) { c.TrustIncomingIdentity = true }
}

func WithSkip(skip func(*gin.Context) bool) Option {
	return func(c *config) { c.Skip = skip }
}

func WithCustomAttributes(attributes func(*gin.Context) []attribute.KeyValue) Option {
	return func(c *config) { c.CustomAttributes = attributes }
}

func WithSpanNameFormatter(formatter func(*gin.Context) string) Option {
	return func(c *config) { c.SpanNameFormatter = formatter }
}

func WithCaptureHeaders(names ...string) Option {
	return func(c *config) { c.CaptureHeaders = append(c.CaptureHeaders, names...) }
}

func WithSensitiveHeaders(names ...string) Option {
	return func(c *config) { c.SensitiveHeaders = append(c.SensitiveHeaders, names...) }
}

func WithCaptureClientIP() Option {
	return func(c *config) { c.ClientIP = true }
}

func newConfig(options []Option) config {
	var c config
	for _, option := range options {
		if option != nil {
			option(&c)
		}
	}
	return c
}

func (c config) skip(ctx *gin.Context) bool {
	return c.Skip != nil && c.Skip(ctx)
}
