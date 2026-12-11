package anectico

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"maps"
	"runtime"
	"strings"
	"time"

	"go.anectico.com/sdk/internal/exceptiontype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const randomIDBytes = 16

type ErrorLevel string

const (
	ErrorLevelDebug   ErrorLevel = "debug"
	ErrorLevelInfo    ErrorLevel = "info"
	ErrorLevelWarning ErrorLevel = "warning"
	ErrorLevelError   ErrorLevel = "error"
	ErrorLevelFatal   ErrorLevel = "fatal"
)

type ErrorOption func(*errorConfig)

type errorConfig struct {
	tags        map[string]string
	extras      map[string]any
	stackTrace  []uintptr
	level       ErrorLevel
	fingerprint []string
	timestamp   time.Time
}

func WithErrorLevel(level ErrorLevel) ErrorOption {
	return func(cfg *errorConfig) { cfg.level = level }
}

func WithTags(tags map[string]string) ErrorOption {
	return func(cfg *errorConfig) {
		if cfg.tags == nil {
			cfg.tags = map[string]string{}
		}
		maps.Copy(cfg.tags, tags)
	}
}

func WithExtras(extras map[string]any) ErrorOption {
	return func(cfg *errorConfig) {
		if cfg.extras == nil {
			cfg.extras = map[string]any{}
		}
		maps.Copy(cfg.extras, extras)
	}
}

func WithStackTrace(programCounters []uintptr) ErrorOption {
	return func(cfg *errorConfig) { cfg.stackTrace = programCounters }
}

func WithFingerprint(fingerprint ...string) ErrorOption {
	return func(cfg *errorConfig) { cfg.fingerprint = fingerprint }
}

func WithErrorTimestamp(timestamp time.Time) ErrorOption {
	return func(cfg *errorConfig) { cfg.timestamp = timestamp }
}

func applyErrorOptions(level ErrorLevel, opts []ErrorOption) *errorConfig {
	cfg := &errorConfig{level: level}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.level == "" {
		cfg.level = level
	}
	return cfg
}

func (c *Client) CaptureError(ctx context.Context, err error, opts ...ErrorOption) string {
	if err == nil || !c.telemetryRunning() {
		return ""
	}
	cfg := applyErrorOptions(ErrorLevelError, opts)
	if cfg.level != ErrorLevelFatal && !sampled(c.cfg.errorsSampleRate) {
		return ""
	}
	if cfg.stackTrace == nil {
		cfg.stackTrace = callers(3, c.cfg.stackFrames)
	}
	span := c.startCaptureSpan(ctx, captureErrorSpanName, cfg)
	defer span.End()
	span.SetStatus(codes.Error, err.Error())
	eventOpts := []trace.EventOption{trace.WithAttributes(
		attribute.String("exception.type", exceptiontype.Of(err)),
		attribute.String("exception.message", err.Error()),
		attribute.String("exception.stacktrace", formatStackTrace(cfg.stackTrace)),
	)}
	if !cfg.timestamp.IsZero() {
		eventOpts = append(eventOpts, trace.WithTimestamp(cfg.timestamp))
	}
	span.AddEvent("exception", eventOpts...)
	if frames := stacktraceFramesJSON(cfg.stackTrace); frames != "" {
		span.SetAttributes(attribute.String(stacktraceFramesAttributeKey, frames))
	}
	c.decorateCapture(ctx, span, cfg)
	errorID := randomHexID()
	span.SetAttributes(attribute.String("error.id", errorID))
	c.errorsCaptured.Add(1)
	return errorID
}

func (c *Client) CaptureMessage(ctx context.Context, message string, opts ...ErrorOption) string {
	if message == "" || !c.telemetryRunning() {
		return ""
	}
	cfg := applyErrorOptions(ErrorLevelInfo, opts)
	if cfg.level != ErrorLevelFatal && !sampled(c.cfg.errorsSampleRate) {
		return ""
	}
	span := c.startCaptureSpan(ctx, captureMessageSpanName, cfg)
	defer span.End()
	if cfg.level == ErrorLevelError || cfg.level == ErrorLevelFatal {
		span.SetStatus(codes.Error, message)
	} else {
		span.SetStatus(codes.Ok, message)
	}
	span.AddEvent("message", trace.WithAttributes(
		attribute.String("message.level", string(cfg.level)),
		attribute.String("message.content", message),
	))
	c.decorateCapture(ctx, span, cfg)
	messageID := randomHexID()
	span.SetAttributes(attribute.String("message.id", messageID))
	c.errorsCaptured.Add(1)
	return messageID
}

func (c *Client) startCaptureSpan(ctx context.Context, name string, cfg *errorConfig) trace.Span {
	var spanOpts []trace.SpanStartOption
	if !cfg.timestamp.IsZero() {
		spanOpts = append(spanOpts, trace.WithTimestamp(cfg.timestamp))
	}
	_, span := c.tracer.Start(ctx, name, spanOpts...)
	return span
}

func (c *Client) decorateCapture(ctx context.Context, span trace.Span, cfg *errorConfig) {
	span.SetAttributes(
		attribute.String("error.level", string(cfg.level)),
		attribute.String("anectico.tag.error.level", string(cfg.level)),
	)
	if c.cfg.environment != "" {
		span.SetAttributes(attribute.String("error.environment", c.cfg.environment))
	}
	if c.cfg.release != "" {
		span.SetAttributes(attribute.String("error.release", c.cfg.release))
	}
	if id := scopedDistinctID(ctx); id != "" {
		span.SetAttributes(attribute.String(distinctIDAttribute, id))
	}
	for k, v := range cfg.tags {
		span.SetAttributes(attribute.String(captureTagAttributeKey(k), v))
	}
	for k, v := range cfg.extras {
		span.SetAttributes(attribute.String("extra."+k, fmt.Sprintf("%v", v)))
	}
	if len(cfg.fingerprint) > 0 {
		span.SetAttributes(attribute.String("error.fingerprint", strings.Join(cfg.fingerprint, ",")))
	}
	if crumbs, ok := c.breadcrumbsFor(ctx).drain(); ok {
		span.SetAttributes(attribute.String(breadcrumbsAttributeKey, crumbs))
	}
}

func sampled(rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return true
	}
	return float64(binary.LittleEndian.Uint64(raw[:]))/float64(^uint64(0)) < rate
}

func callers(skip, maxDepth int) []uintptr {
	if maxDepth <= 0 {
		return nil
	}
	pcs := make([]uintptr, maxDepth)
	n := runtime.Callers(skip, pcs)
	return pcs[:n]
}

func formatStackTrace(pcs []uintptr) string {
	if len(pcs) == 0 {
		return ""
	}
	var sb strings.Builder
	frames := runtime.CallersFrames(pcs)
	for {
		frame, more := frames.Next()
		fmt.Fprintf(&sb, "%s\n\t%s:%d\n", frame.Function, frame.File, frame.Line)
		if !more {
			break
		}
	}
	return sb.String()
}

func randomHexID() string {
	b := make([]byte, randomIDBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%032x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func captureTagAttributeKey(key string) string {
	if strings.HasPrefix(key, "anectico.tag.") || strings.HasPrefix(key, "tag.") {
		return key
	}
	return "anectico.tag." + key
}
