package anectico

import (
	"context"
	"fmt"
	"maps"
	"time"
)

type CaptureOption func(*analyticsEvent)

func WithDistinctID(distinctID string) CaptureOption {
	return func(e *analyticsEvent) { e.DistinctID = distinctID }
}

func WithGroups(groups map[string]string) CaptureOption {
	cleaned := cleanGroups(groups)
	return func(e *analyticsEvent) {
		if len(cleaned) == 0 {
			return
		}
		if e.groups == nil {
			e.groups = make(map[string]string, len(cleaned))
		}
		maps.Copy(e.groups, cleaned)
	}
}

func WithSessionID(sessionID string) CaptureOption {
	return func(e *analyticsEvent) { e.SessionID = sessionID }
}

func WithMessageID(messageID string) CaptureOption {
	return func(e *analyticsEvent) { e.MessageID = messageID }
}

func WithTimestamp(timestamp time.Time) CaptureOption {
	return func(e *analyticsEvent) {
		if !timestamp.IsZero() {
			e.Timestamp = timestamp.UTC().Format(time.RFC3339Nano)
		}
	}
}

func (c *Client) productAnalytics() (*analyticsQueue, error) {
	if c.analytics == nil {
		return nil, fmt.Errorf("%w: product events need WithCaptureAPIKey", ErrNotConfigured)
	}
	if c.shutdown.Load() {
		return nil, ErrShutdown
	}
	return c.analytics, nil
}

func (c *Client) Capture(ctx context.Context, event string, properties map[string]any, opts ...CaptureOption) (string, error) {
	a, err := c.productAnalytics()
	if err != nil {
		return "", err
	}
	return a.Capture(ctx, event, properties, opts...)
}

func (c *Client) CaptureRevenue(ctx context.Context, event string, amount float64, currency string, properties map[string]any, opts ...CaptureOption) (string, error) {
	a, err := c.productAnalytics()
	if err != nil {
		return "", err
	}
	return a.CaptureRevenue(ctx, event, amount, currency, properties, opts...)
}

func (c *Client) CaptureVerification(ctx context.Context, event string, properties map[string]any, opts ...CaptureOption) (string, error) {
	a, err := c.productAnalytics()
	if err != nil {
		return "", err
	}
	return a.CaptureVerification(ctx, event, properties, opts...)
}

func (c *Client) Identify(ctx context.Context, distinctID string, properties map[string]any, opts ...CaptureOption) (string, error) {
	a, err := c.productAnalytics()
	if err != nil {
		return "", err
	}
	return a.Identify(ctx, distinctID, properties, opts...)
}

func (c *Client) Group(ctx context.Context, groupType, groupKey string, properties map[string]any, opts ...CaptureOption) (string, error) {
	a, err := c.productAnalytics()
	if err != nil {
		return "", err
	}
	return a.Group(ctx, groupType, groupKey, properties, opts...)
}

func (c *Client) OptOut() {
	if c.analytics != nil {
		c.analytics.optOut()
	}
}

func (c *Client) OptIn() {
	if c.analytics != nil {
		c.analytics.optIn()
	}
}
