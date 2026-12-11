package anectico

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/otel/baggage"
)

type ActivityContext struct {
	AccountType string
	AccountKey  string
	OperationID string
	AttemptID   string
}

func activityKeys() [4]string {
	return [4]string{"anectico.account.type", "anectico.account.key", "anectico.operation.id", "anectico.attempt.id"}
}

func validActivityValue(v string) bool {
	return v != "" && len(v) <= 255 && utf8.ValidString(v) && strings.TrimSpace(v) == v && !strings.ContainsFunc(v, unicode.IsControl)
}

func ContextWithActivity(ctx context.Context, activity ActivityContext) (context.Context, error) {
	if (activity.AccountType == "") != (activity.AccountKey == "") || (activity.AttemptID != "" && activity.OperationID == "") {
		return ctx, fmt.Errorf("%w: activity requires account type/key together and an operation for an attempt", ErrInvalidArgument)
	}
	b := baggage.FromContext(ctx)
	for i, value := range [4]string{activity.AccountType, activity.AccountKey, activity.OperationID, activity.AttemptID} {
		key := activityKeys()[i]
		b = b.DeleteMember(key)
		if value == "" {
			continue
		}
		if !validActivityValue(value) {
			return ctx, fmt.Errorf("%w: activity values require 1–255 UTF-8 bytes without controls or surrounding whitespace", ErrInvalidArgument)
		}
		member, err := baggage.NewMember(key, value)
		if err != nil {
			return ctx, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
		b, err = b.SetMember(member)
		if err != nil {
			return ctx, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
	}
	return baggage.ContextWithBaggage(ctx, b), nil
}

func activityAttributes(ctx context.Context) map[string]string {
	out := make(map[string]string)
	b := baggage.FromContext(ctx)
	for _, key := range activityKeys() {
		if v := b.Member(key).Value(); validActivityValue(v) {
			out[key] = v
		}
	}
	if out["anectico.account.type"] == "" || out["anectico.account.key"] == "" {
		delete(out, "anectico.account.type")
		delete(out, "anectico.account.key")
	}
	if out["anectico.operation.id"] == "" {
		delete(out, "anectico.attempt.id")
	}
	return out
}
