package anecticofiber

import (
	"fmt"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	anectico "go.anectico.com/sdk"
	"go.anectico.com/sdk/instrumentation/fiber/internal/httpattrs"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type fasthttpHeaderCarrier struct {
	c fiber.Ctx
}

var _ propagation.TextMapCarrier = fasthttpHeaderCarrier{}

func (h fasthttpHeaderCarrier) Get(key string) string {
	return string(h.c.Request().Header.Peek(key))
}

func (h fasthttpHeaderCarrier) Set(key, value string) {
	h.c.Request().Header.Set(key, value)
}

func (h fasthttpHeaderCarrier) Keys() []string {
	keys := make([]string, 0, h.c.Request().Header.Len())
	for key := range h.c.Request().Header.All() {
		keys = append(keys, string(key))
	}
	return keys
}

func Middleware(client *anectico.Client, options ...Option) fiber.Handler {
	opts := newConfig(options)
	defaultName := opts.SpanNameFormatter == nil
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

	return func(c fiber.Ctx) error {
		if opts.skip(c) {
			return c.Next()
		}

		start := time.Now()

		spanName := opts.SpanNameFormatter(c)

		ctx := anecticootel.Propagator().Extract(
			c.Context(),
			fasthttpHeaderCarrier{c: c},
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

		httpattrs.Set(span,
			attribute.String("http.request.method", c.Method()),
			attribute.String("url.full", httpattrs.SanitizeURL(c.OriginalURL())),
			attribute.String("url.path", c.Path()),
			attribute.String("url.scheme", c.Protocol()),
			attribute.String("server.address", c.Hostname()),
			attribute.String("user_agent.original", string(c.Request().Header.UserAgent())),
		)
		if opts.ClientIP {
			httpattrs.Set(span, attribute.String("client.address", c.IP()))
		}

		captureRequestHeaders(span, c, opts.CaptureHeaders, sensitiveHeaders)

		if requestID := c.Get("X-Request-ID"); requestID != "" {
			httpattrs.Set(span, attribute.String("http.request_id", requestID))
		}

		if opts.CustomAttributes != nil {
			customAttrs := opts.CustomAttributes(c)
			httpattrs.Set(span, customAttrs...)
		}

		c.SetContext(ctx)

		err := c.Next()
		if defaultName {
			span.SetName(defaultSpanName(c))
		}
		if route := c.Route().Path; route != "" {
			httpattrs.Set(span, attribute.String("http.route", route))
		}
		responseErr := handleErrorResponse(c, err)

		duration := time.Since(start)

		statusCode := c.Response().StatusCode()
		responseSize := len(c.Response().Body())

		httpattrs.Set(span,
			attribute.Int("http.response.status_code", statusCode),
			attribute.Int("http.response_content_length", responseSize),
			attribute.Int64("http.duration_ms", duration.Milliseconds()),
		)

		setSpanStatus(span, statusCode)
		if err != nil && statusCode >= fiber.StatusInternalServerError {

			errorID := client.CaptureError(ctx, err,
				anectico.WithTags(map[string]string{
					"http.request.method":       c.Method(),
					"http.route":                c.Route().Path,
					"http.response.status_code": fmt.Sprintf("%d", statusCode),
				}),
			)

			span.AddEvent("exception", trace.WithAttributes(
				attribute.String("exception.type", fmt.Sprintf("%T", err)),
				attribute.String("exception.message", err.Error()),
				attribute.String("error.id", errorID),
			))
		}

		for _, paramName := range c.Route().Params {
			paramValue := c.Params(paramName)
			httpattrs.Set(span, attribute.String("http.route.param."+paramName, paramValue))
		}

		for key, value := range c.Request().URI().QueryArgs().All() {
			keyStr := string(key)
			if !httpattrs.IsSensitiveQueryParam(keyStr) {
				httpattrs.Set(span, attribute.String("http.query."+keyStr, string(value)))
			}
		}

		return responseErr
	}
}

func handleErrorResponse(c fiber.Ctx, err error) error {
	if err == nil {
		return nil
	}
	if handlerErr := c.App().ErrorHandler(c, err); handlerErr != nil {
		return c.SendStatus(fiber.StatusInternalServerError)
	}
	return nil
}

func defaultSpanName(c fiber.Ctx) string {
	route := c.Route().Path
	if route == "" {
		route = c.Path()
	}
	return fmt.Sprintf("%s %s", c.Method(), route)
}

func setSpanStatus(span trace.Span, statusCode int) {
	switch {
	case statusCode >= 500:
		span.SetStatus(codes.Error, fmt.Sprintf("HTTP %d", statusCode))
	case statusCode >= 400:

		span.SetStatus(codes.Unset, "")
	default:
		span.SetStatus(codes.Ok, "")
	}
}

type Option func(*config)

type config struct {
	TrustIncomingIdentity bool
	Skip                  func(fiber.Ctx) bool
	CustomAttributes      func(fiber.Ctx) []attribute.KeyValue
	SpanNameFormatter     func(fiber.Ctx) string
	CaptureHeaders        []string
	SensitiveHeaders      []string
	ClientIP              bool
}

func WithTrustIncomingIdentity() Option {
	return func(c *config) { c.TrustIncomingIdentity = true }
}

func WithSkip(skip func(fiber.Ctx) bool) Option {
	return func(c *config) { c.Skip = skip }
}

func WithCustomAttributes(attributes func(fiber.Ctx) []attribute.KeyValue) Option {
	return func(c *config) { c.CustomAttributes = attributes }
}

func WithSpanNameFormatter(formatter func(fiber.Ctx) string) Option {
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

func (c config) skip(ctx fiber.Ctx) bool {
	return c.Skip != nil && c.Skip(ctx)
}

func captureRequestHeaders(span trace.Span, c fiber.Ctx, headers []string, sensitive map[string]bool) {
	for _, header := range headers {
		value := c.Get(header)
		if value == "" {
			continue
		}
		if sensitive[strings.ToLower(header)] {
			value = "[REDACTED]"
		}
		httpattrs.Set(span, attribute.String("http.request.header."+header, value))
	}
}
