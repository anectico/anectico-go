package anecticoecho

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/labstack/echo/v5"
	anectico "go.anectico.com/sdk"
	"go.anectico.com/sdk/instrumentation/echo/internal/httpattrs"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func Middleware(client *anectico.Client, options ...Option) echo.MiddlewareFunc {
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

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			if opts.skip(c) {
				return next(c)
			}

			start := time.Now()

			spanName := opts.SpanNameFormatter(c)

			ctx := anecticootel.Propagator().Extract(
				c.Request().Context(),
				propagation.HeaderCarrier(c.Request().Header),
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
			defer span.End()

			req := c.Request()
			httpattrs.Set(span,
				attribute.String("http.request.method", req.Method),
				attribute.String("http.route", c.Path()),
				attribute.String("url.full", httpattrs.SanitizeURL(req.URL.String())),
				attribute.String("url.path", req.URL.Path),
				attribute.String("url.scheme", req.URL.Scheme),
				attribute.String("server.address", req.Host),
				attribute.String("user_agent.original", req.UserAgent()),
			)
			if opts.ClientIP {
				httpattrs.Set(span, attribute.String("client.address", c.RealIP()))
			}

			captureRequestHeaders(span, req.Header, opts.CaptureHeaders, sensitiveHeaders)

			if requestID := req.Header.Get("X-Request-ID"); requestID != "" {
				httpattrs.Set(span, attribute.String("http.request_id", requestID))
			}

			if opts.CustomAttributes != nil {
				customAttrs := opts.CustomAttributes(c)
				httpattrs.Set(span, customAttrs...)
			}

			c.SetRequest(req.WithContext(ctx))

			err := next(c)
			if err != nil {
				c.Echo().HTTPErrorHandler(c, err)
			}

			duration := time.Since(start)

			statusCode, size := responseState(c)

			httpattrs.Set(span,
				attribute.Int("http.response.status_code", statusCode),
				attribute.Int64("http.response_content_length", size),
				attribute.Int64("http.duration_ms", duration.Milliseconds()),
			)

			recordOutcome(ctx, client, span, c, err, statusCode)
			captureRouteParams(span, c)
			captureQueryParams(span, c)

			return nil
		}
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

func recordOutcome(ctx context.Context, client *anectico.Client, span trace.Span, c *echo.Context, err error, statusCode int) {
	setSpanStatus(span, statusCode)
	if err == nil || statusCode < http.StatusInternalServerError {
		return
	}

	errorID := client.CaptureError(ctx, err,
		anectico.WithTags(map[string]string{
			"http.request.method":       c.Request().Method,
			"http.route":                c.Path(),
			"http.response.status_code": fmt.Sprintf("%d", statusCode),
		}),
	)

	span.AddEvent("exception", trace.WithAttributes(
		attribute.String("exception.type", fmt.Sprintf("%T", err)),
		attribute.String("exception.message", err.Error()),
		attribute.String("error.id", errorID),
	))
}

func responseState(c *echo.Context) (int, int64) {
	res, err := echo.UnwrapResponse(c.Response())
	if err != nil {
		return http.StatusOK, 0
	}
	if res.Status == 0 {
		return http.StatusOK, res.Size
	}
	return res.Status, res.Size
}

func captureRouteParams(span trace.Span, c *echo.Context) {
	for _, value := range c.PathValues() {
		httpattrs.Set(span, attribute.String("http.route.param."+value.Name, value.Value))
	}
}

func captureQueryParams(span trace.Span, c *echo.Context) {
	for key := range c.Request().URL.Query() {
		if !httpattrs.IsSensitiveQueryParam(key) {
			httpattrs.Set(span, attribute.String("http.query."+key, c.QueryParam(key)))
		}
	}
}

func defaultSpanName(c *echo.Context) string {
	route := c.Path()
	if route == "" {
		route = c.Request().URL.Path
	}
	return fmt.Sprintf("%s %s", c.Request().Method, route)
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
	Skip                  func(*echo.Context) bool
	CustomAttributes      func(*echo.Context) []attribute.KeyValue
	SpanNameFormatter     func(*echo.Context) string
	CaptureHeaders        []string
	SensitiveHeaders      []string
	ClientIP              bool
}

func WithTrustIncomingIdentity() Option {
	return func(c *config) { c.TrustIncomingIdentity = true }
}

func WithSkip(skip func(*echo.Context) bool) Option {
	return func(c *config) { c.Skip = skip }
}

func WithCustomAttributes(attributes func(*echo.Context) []attribute.KeyValue) Option {
	return func(c *config) { c.CustomAttributes = attributes }
}

func WithSpanNameFormatter(formatter func(*echo.Context) string) Option {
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

func (c config) skip(ctx *echo.Context) bool {
	return c.Skip != nil && c.Skip(ctx)
}
