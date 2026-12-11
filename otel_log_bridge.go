package anectico

import (
	"context"
	"log/slog"
	"math"
	"runtime"
	"strconv"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"

	otellog "go.opentelemetry.io/otel/log"
)

type otelLogHandler struct {
	logger otellog.Logger
	level  slog.Level
	attrs  []slog.Attr
}

func newOtelLogHandler(logger otellog.Logger, level slog.Level) *otelLogHandler {
	return &otelLogHandler{logger: logger, level: level}
}

func (h *otelLogHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }

func (h *otelLogHandler) Handle(ctx context.Context, r slog.Record) error {
	var rec otellog.Record
	rec.SetTimestamp(r.Time)
	rec.SetBody(attribute.StringValue(r.Message))
	rec.SetSeverityText(r.Level.String())
	switch {
	case r.Level >= slog.LevelError:
		rec.SetSeverity(otellog.SeverityError)
	case r.Level >= slog.LevelWarn:
		rec.SetSeverity(otellog.SeverityWarn)
	case r.Level >= slog.LevelInfo:
		rec.SetSeverity(otellog.SeverityInfo)
	default:
		rec.SetSeverity(otellog.SeverityDebug)
	}
	appSetSource := false
	for _, a := range h.attrs {
		appSetSource = appSetSource || isSourceLocationKey(a.Key)
		rec.AddAttributes(slogAttrToOtel(a))
	}
	r.Attrs(func(a slog.Attr) bool {
		appSetSource = appSetSource || isSourceLocationKey(a.Key)
		rec.AddAttributes(slogAttrToOtel(a))
		return true
	})
	if !appSetSource {
		addSourceLocation(&rec, r.PC)
	}
	h.logger.Emit(ctx, rec)
	return nil
}

func isSourceLocationKey(key string) bool {
	switch key {
	case "code.file.path", "code.filepath", "code.line.number", "code.lineno", "code.function.name", "code.function":
		return true
	}
	return false
}

func addSourceLocation(rec *otellog.Record, pc uintptr) {
	if pc == 0 {
		return
	}
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File == "" || !utf8.ValidString(frame.File) || !utf8.ValidString(frame.Function) {
		return
	}
	rec.AddAttributes(
		attribute.String("code.file.path", frame.File),
		attribute.Int("code.line.number", frame.Line),
	)
	if frame.Function != "" {
		rec.AddAttributes(attribute.String("code.function.name", frame.Function))
	}
}

func (h *otelLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	n := *h
	n.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &n
}

func (h *otelLogHandler) WithGroup(_ string) slog.Handler { return h }

func slogAttrToOtel(a slog.Attr) attribute.KeyValue {
	switch a.Value.Kind() {
	case slog.KindBool:
		return attribute.Bool(a.Key, a.Value.Bool())
	case slog.KindInt64:
		return attribute.Int64(a.Key, a.Value.Int64())
	case slog.KindUint64:

		if u := a.Value.Uint64(); u <= math.MaxInt64 {
			return attribute.Int64(a.Key, int64(u))
		}
		return attribute.String(a.Key, strconv.FormatUint(a.Value.Uint64(), 10))
	case slog.KindFloat64:
		return attribute.Float64(a.Key, a.Value.Float64())
	default:
		return attribute.String(a.Key, a.Value.String())
	}
}
