package anectico

import (
	"context"
	"maps"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	baggageDistinctIDKey = "anectico.distinct_id"
	distinctIDAttribute  = "anectico.distinct_id"
)

type distinctIDContextKey struct{}

func ContextWithDistinctID(ctx context.Context, distinctID string) context.Context {
	ctx = context.WithValue(ctx, distinctIDContextKey{}, distinctID)
	if distinctID == "" {
		return ctx
	}
	member, err := baggage.NewMemberRaw(baggageDistinctIDKey, distinctID)
	if err != nil {
		return ctx
	}
	b, err := baggage.FromContext(ctx).SetMember(member)
	if err != nil {
		return ctx
	}
	return baggage.ContextWithBaggage(ctx, b)
}

func DistinctIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	v, ok := ctx.Value(distinctIDContextKey{}).(string)
	return v, ok && v != ""
}

func AdoptDistinctIDFromBaggage(ctx context.Context) context.Context {
	if _, ok := DistinctIDFromContext(ctx); ok {
		return ctx
	}
	id := baggage.FromContext(ctx).Member(baggageDistinctIDKey).Value()
	if id == "" {
		return ctx
	}
	return ContextWithDistinctID(ctx, id)
}

func DiscardDistinctIDFromBaggage(ctx context.Context) context.Context {
	b := baggage.FromContext(ctx)
	if b.Member(baggageDistinctIDKey).Value() == "" {
		return ctx
	}
	return baggage.ContextWithBaggage(ctx, b.DeleteMember(baggageDistinctIDKey))
}

func scopedDistinctID(ctx context.Context) string {
	if id, ok := DistinctIDFromContext(ctx); ok {
		return id
	}
	return baggage.FromContext(ctx).Member(baggageDistinctIDKey).Value()
}

type groupsContextKey struct{}

func ContextWithGroups(ctx context.Context, groups map[string]string) context.Context {
	merged, _ := GroupsFromContext(ctx)
	for k, v := range cleanGroups(groups) {
		if merged == nil {
			merged = map[string]string{}
		}
		merged[k] = v
	}
	if len(merged) == 0 {
		return ctx
	}
	return context.WithValue(ctx, groupsContextKey{}, merged)
}

func GroupsFromContext(ctx context.Context) (map[string]string, bool) {
	if ctx == nil {
		return nil, false
	}
	v, ok := ctx.Value(groupsContextKey{}).(map[string]string)
	if !ok || len(v) == 0 {
		return nil, false
	}
	return maps.Clone(v), true
}

func cleanGroups(groups map[string]string) map[string]string {
	var out map[string]string
	for k, v := range groups {
		if k == "" || v == "" {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(groups))
		}
		out[k] = v
	}
	return out
}

type identitySpanProcessor struct{}

func (identitySpanProcessor) OnStart(parent context.Context, s sdktrace.ReadWriteSpan) {
	for key, value := range activityAttributes(parent) {
		s.SetAttributes(attribute.String(key, value))
	}
	if id := scopedDistinctID(parent); id != "" {
		s.SetAttributes(attribute.String(distinctIDAttribute, id))
	}
}

func (identitySpanProcessor) OnEnd(sdktrace.ReadOnlySpan)      {}
func (identitySpanProcessor) Shutdown(context.Context) error   { return nil }
func (identitySpanProcessor) ForceFlush(context.Context) error { return nil }

type identityLogProcessor struct{}

func (identityLogProcessor) OnEmit(ctx context.Context, record *sdklog.Record) error {
	for key, value := range activityAttributes(ctx) {
		record.AddAttributes(attribute.String(key, value))
	}
	if id := scopedDistinctID(ctx); id != "" {
		record.AddAttributes(attribute.String(distinctIDAttribute, id))
	}
	return nil
}

func (identityLogProcessor) Shutdown(context.Context) error   { return nil }
func (identityLogProcessor) ForceFlush(context.Context) error { return nil }
func (identityLogProcessor) Enabled(context.Context, sdklog.EnabledParameters) bool {
	return false
}
