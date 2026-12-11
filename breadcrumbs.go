package anectico

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"time"
)

const (
	maxBreadcrumbs          = 100
	breadcrumbsAttributeKey = "anectico.breadcrumbs"
)

type breadcrumb struct {
	Timestamp string         `json:"timestamp"`
	Category  string         `json:"category"`
	Message   string         `json:"message"`
	Level     string         `json:"level"`
	Data      map[string]any `json:"data,omitempty"`
}

type BreadcrumbOption func(*breadcrumbConfig)

type breadcrumbConfig struct {
	level ErrorLevel
	data  map[string]any
}

func WithBreadcrumbLevel(level ErrorLevel) BreadcrumbOption {
	return func(cfg *breadcrumbConfig) { cfg.level = level }
}

func WithBreadcrumbData(data map[string]any) BreadcrumbOption {
	return func(cfg *breadcrumbConfig) { cfg.data = data }
}

type breadcrumbsContextKey struct{}

func ContextWithBreadcrumbs(ctx context.Context) context.Context {
	return context.WithValue(ctx, breadcrumbsContextKey{}, newBreadcrumbBuffer())
}

func (c *Client) breadcrumbsFor(ctx context.Context) *breadcrumbBuffer {
	if ctx != nil {
		if buffer, ok := ctx.Value(breadcrumbsContextKey{}).(*breadcrumbBuffer); ok {
			return buffer
		}
	}
	return c.breadcrumbs
}

func (c *Client) AddBreadcrumb(ctx context.Context, category, message string, opts ...BreadcrumbOption) {
	if !c.telemetryRunning() {
		return
	}
	cfg := applyBreadcrumbOptions(opts)
	c.breadcrumbsFor(ctx).add(category, message, cfg.level, cfg.data)
}

type breadcrumbBuffer struct {
	mu     sync.Mutex
	crumbs []breadcrumb
}

func newBreadcrumbBuffer() *breadcrumbBuffer {
	return &breadcrumbBuffer{}
}

func (b *breadcrumbBuffer) add(category, message string, level ErrorLevel, data map[string]any) {
	if level == "" {
		level = ErrorLevelInfo
	}
	crumb := breadcrumb{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Category:  category,
		Message:   message,
		Level:     string(level),
		Data:      copyData(data),
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.crumbs) >= maxBreadcrumbs {
		copy(b.crumbs, b.crumbs[1:])
		b.crumbs[len(b.crumbs)-1] = crumb
		return
	}
	b.crumbs = append(b.crumbs, crumb)
}

func (b *breadcrumbBuffer) serialize() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.crumbs) == 0 {
		return "", false
	}
	payload, err := json.Marshal(b.crumbs)
	if err != nil {
		return "", false
	}
	return string(payload), true
}

func (b *breadcrumbBuffer) clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.crumbs = b.crumbs[:0]
}

func (b *breadcrumbBuffer) drain() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.crumbs) == 0 {
		return "", false
	}
	payload, err := json.Marshal(b.crumbs)
	b.crumbs = b.crumbs[:0]
	if err != nil {
		return "", false
	}
	return string(payload), true
}

func copyData(data map[string]any) map[string]any {
	if len(data) == 0 {
		return nil
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return nil
	}
	var out map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&out) != nil {
		return nil
	}
	return out
}

func applyBreadcrumbOptions(opts []BreadcrumbOption) breadcrumbConfig {
	cfg := breadcrumbConfig{level: ErrorLevelInfo}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}
