package httpattrs

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode/utf8"

	"go.anectico.com/sdk/instrumentation/fiber/internal/httpurl"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	MaxKeyBytes   = 512
	MaxValueBytes = 32_768
	markerSuffix  = ".truncated"
)

func SanitizeURL(raw string) string {
	return httpurl.Sanitize(raw)
}

func IsSensitiveQueryParam(key string) bool {
	switch strings.ToLower(key) {
	case "password", "token", "api_key", "apikey", "secret",
		"authorization", "auth", "session", "access_token", "refresh_token":
		return true
	default:
		return false
	}
}

func Set(span trace.Span, attrs ...attribute.KeyValue) {
	span.SetAttributes(Bound(attrs...)...)
}

func Bound(attrs ...attribute.KeyValue) []attribute.KeyValue {
	bounded := make([]attribute.KeyValue, 0, len(attrs)*2)
	for _, attr := range attrs {
		value, valueTruncated := boundValue(attr)
		key, keyTruncated := boundKey(string(attr.Key), valueTruncated)
		value.Key = attribute.Key(key)
		bounded = append(bounded, value)
		if keyTruncated || valueTruncated {
			bounded = append(bounded, attribute.Bool(key+markerSuffix, true))
		}
	}
	return bounded
}

func boundValue(attr attribute.KeyValue) (attribute.KeyValue, bool) {
	switch attr.Value.Type() {
	case attribute.STRING:
		value, truncated := truncateUTF8(attr.Value.AsString(), MaxValueBytes)
		return attribute.String(string(attr.Key), value), truncated
	case attribute.STRINGSLICE:
		values := attr.Value.AsStringSlice()
		truncated := false
		for i, value := range values {
			var itemTruncated bool
			values[i], itemTruncated = truncateUTF8(value, MaxValueBytes)
			truncated = truncated || itemTruncated
		}
		return attribute.StringSlice(string(attr.Key), values), truncated
	default:
		return attr, false
	}
}

func boundKey(key string, markerNeeded bool) (string, bool) {
	rawKey := key
	invalidUTF8 := !utf8.ValidString(key)
	key = strings.ToValidUTF8(key, "\uFFFD")
	limit := MaxKeyBytes
	if markerNeeded || invalidUTF8 || len(key) > MaxKeyBytes {
		limit -= len(markerSuffix)
	}
	if len(key) <= limit && !invalidUTF8 {
		return key, false
	}
	digest := sha256.Sum256([]byte(rawKey))
	hashSuffix := "~" + hex.EncodeToString(digest[:6])
	prefix, _ := truncateUTF8(key, limit-len(hashSuffix))
	return prefix + hashSuffix, true
}

func truncateUTF8(value string, limit int) (string, bool) {
	invalidUTF8 := !utf8.ValidString(value)
	value = strings.ToValidUTF8(value, "\uFFFD")
	if len(value) <= limit {
		return value, invalidUTF8
	}
	value = value[:limit]
	for !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value, true
}
