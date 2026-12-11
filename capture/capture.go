package capture

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultTimeout = 10 * time.Second

	capturePath      = "/api/v1/capture"
	maxEvents        = 100
	maxRequestBytes  = 1 << 20
	maxResponseBytes = 64 << 10
	receiptVersion   = 1
	uuidPattern      = "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
	nilUUID          = "00000000-0000-0000-0000-000000000000"
	failurePrefix    = "CAPTURE_FAILURE_CODE_"
	retryAfterChange = "CAPTURE_RETRY_AFTER_CHANGE"
	retryBackoff     = "CAPTURE_RETRY_BACKOFF"
)

type Error string

func (e Error) Error() string { return string(e) }

const (
	ErrInvalidConfig      Error = "capture: invalid configuration"
	ErrInvalidEvent       Error = "capture: invalid event"
	ErrUnexpectedResponse Error = "capture: unexpected response"
	ErrNotAccepted        Error = "capture: not every event was accepted"
)

type Config struct {
	Endpoint    string
	APIKey      string
	HTTPClient  *http.Client
	Release     string
	Environment string
}

type Client struct {
	endpoint    string
	apiKey      string
	http        *http.Client
	release     string
	environment string
}

type Event struct {
	Event      string
	DistinctID string
	Properties map[string]any
	Set        map[string]any
	SetOnce    map[string]any
	MessageID  string
	Timestamp  time.Time
}

type Delivery string

const (
	DeliveryQueued   Delivery = "queued"
	DeliveryRejected Delivery = "rejected"
	DeliveryUnknown  Delivery = "unknown"
)

type Item struct {
	MessageID string
	Delivery  Delivery
	Reason    string
	Field     string
	Rule      string
}

type Result struct {
	Status    int
	RequestID string
	Items     []Item
}

func (r Result) Accepted() bool {
	if len(r.Items) == 0 {
		return false
	}
	for _, item := range r.Items {
		if item.Delivery != DeliveryQueued {
			return false
		}
	}
	return true
}

func New(cfg Config) (*Client, error) {
	endpoint := strings.TrimSuffix(strings.TrimSpace(cfg.Endpoint), "/")
	parsed, err := url.ParseRequestURI(endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || strings.ContainsAny(endpoint, "?#") {
		return nil, fmt.Errorf("%w: endpoint must be an absolute http(s) URL without userinfo, query or fragment", ErrInvalidConfig)
	}
	key := strings.TrimSpace(cfg.APIKey)
	if key == "" {
		return nil, fmt.Errorf("%w: a capture API key is required", ErrInvalidConfig)
	}
	client := &http.Client{Timeout: DefaultTimeout}
	if cfg.HTTPClient != nil {
		clone := *cfg.HTTPClient
		client = &clone
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		endpoint:    endpoint,
		apiKey:      key,
		http:        client,
		release:     strings.TrimSpace(cfg.Release),
		environment: strings.TrimSpace(cfg.Environment),
	}, nil
}

func (c *Client) Send(ctx context.Context, events ...Event) (Result, error) {
	prepared := make([]Event, len(events))
	now := time.Now()
	for i, event := range events {
		if event.MessageID == "" {
			event.MessageID = rand.Text()
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = now
		}
		event.Properties = c.stamp(event.Properties)
		prepared[i] = event
	}
	body, err := Encode(prepared...)
	if err != nil {
		return Result{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+capturePath, bytes.NewReader(body))
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return Result{}, c.transportError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return Result{Status: resp.StatusCode}, c.transportError(err)
	}
	if len(raw) > maxResponseBytes {
		return Result{Status: resp.StatusCode}, fmt.Errorf("%w: oversized acknowledgement", ErrUnexpectedResponse)
	}
	result, err := decodeReceipt(raw, resp.StatusCode, len(prepared))
	if err != nil {
		return Result{Status: resp.StatusCode}, err
	}
	for i := range result.Items {
		result.Items[i].MessageID = prepared[i].MessageID
	}
	if !result.Accepted() {
		return result, ErrNotAccepted
	}
	return result, nil
}

func Encode(events ...Event) ([]byte, error) {
	if len(events) == 0 || len(events) > maxEvents {
		return nil, fmt.Errorf("%w: a request carries 1 to %d events", ErrInvalidEvent, maxEvents)
	}
	wire := make([]wireEvent, len(events))
	for i, event := range events {
		if strings.TrimSpace(event.Event) == "" || strings.TrimSpace(event.DistinctID) == "" {
			return nil, fmt.Errorf("%w: event %d needs a name and a distinct id", ErrInvalidEvent, i)
		}
		wire[i] = wireEvent{
			Event:      event.Event,
			DistinctID: event.DistinctID,
			Properties: event.Properties,
			Set:        event.Set,
			SetOnce:    event.SetOnce,
			MessageID:  event.MessageID,
		}
		if !event.Timestamp.IsZero() {
			wire[i].Timestamp = event.Timestamp.UTC().Format(time.RFC3339Nano)
		}
	}
	body, err := json.Marshal(wireBatch{Events: wire})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}
	if len(body) > maxRequestBytes {
		return nil, fmt.Errorf("%w: the request exceeds %d bytes", ErrInvalidEvent, maxRequestBytes)
	}
	return body, nil
}

type wireBatch struct {
	Events []wireEvent `json:"events"`
}

type wireEvent struct {
	Event      string         `json:"event"`
	DistinctID string         `json:"distinct_id"`
	Properties map[string]any `json:"properties,omitempty"`
	Set        map[string]any `json:"set,omitempty"`
	SetOnce    map[string]any `json:"set_once,omitempty"`
	MessageID  string         `json:"message_id,omitempty"`
	Timestamp  string         `json:"timestamp,omitempty"`
}

func (c *Client) stamp(properties map[string]any) map[string]any {
	if c.release == "" && c.environment == "" {
		return properties
	}
	merged := make(map[string]any, len(properties)+2)
	if c.release != "" {
		merged["$release"] = c.release
	}
	if c.environment != "" {
		merged["$environment"] = c.environment
	}
	for key, value := range properties {
		merged[key] = value
	}
	return merged
}

func (c *Client) transportError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("capture: send: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("capture: send: %w", context.DeadlineExceeded)
	}
	return errors.New("capture: send: " + strings.ReplaceAll(err.Error(), c.apiKey, "[redacted]"))
}

type receipt struct {
	Version   *int            `json:"version"`
	RequestID string          `json:"request_id"`
	Batch     *receiptBatch   `json:"batch"`
	Failure   *receiptFailure `json:"failure"`
}

type receiptBatch struct {
	Received *int          `json:"received"`
	Queued   *int          `json:"queued"`
	Rejected *int          `json:"rejected"`
	Unknown  *int          `json:"unknown"`
	Items    []receiptItem `json:"items"`
}

type receiptItem struct {
	Index    *int   `json:"index"`
	Delivery string `json:"delivery"`
	Code     string `json:"code"`
	Retry    string `json:"retry"`
	Field    string `json:"field"`
	Rule     string `json:"rule"`
}

type receiptFailure struct {
	Code  string `json:"code"`
	Retry string `json:"retry"`
}

func decodeReceipt(raw []byte, status, count int) (Result, error) {
	invalid := fmt.Errorf("%w: invalid capture acknowledgement", ErrUnexpectedResponse)
	var r receipt
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&r); err != nil {
		return Result{}, invalid
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Result{}, invalid
	}
	if r.Version == nil || *r.Version != receiptVersion || !canonicalUUID(r.RequestID) || (r.Batch == nil) == (r.Failure == nil) {
		return Result{}, invalid
	}
	var items []Item
	var ok bool
	if r.Failure != nil {
		items, ok = failureItems(r.Failure, status, count)
	} else {
		items, ok = batchItems(r.Batch, status, count)
	}
	if !ok {
		return Result{}, invalid
	}
	return Result{Status: status, RequestID: r.RequestID, Items: items}, nil
}

func batchItems(b *receiptBatch, status, count int) ([]Item, bool) {
	if status != http.StatusOK || b.Received == nil || *b.Received != count || len(b.Items) != count || b.Queued == nil || b.Rejected == nil || b.Unknown == nil {
		return nil, false
	}
	items := make([]Item, count)
	tally := map[Delivery]int{}
	for i, raw := range b.Items {
		if raw.Index == nil || *raw.Index != i {
			return nil, false
		}
		delivery, ok := itemDelivery(raw)
		if !ok {
			return nil, false
		}
		items[i] = Item{Delivery: delivery}
		if delivery != DeliveryQueued {
			items[i].Reason = strings.ToLower(strings.TrimPrefix(raw.Code, failurePrefix))
		}
		if raw.Code == failurePrefix+"INVALID_EVENT" {
			items[i].Field = raw.Field
			if rule := strings.TrimPrefix(raw.Rule, "CAPTURE_REFUSAL_RULE_"); rule != "UNSPECIFIED" {
				items[i].Rule = strings.ToLower(rule)
			}
		}
		tally[delivery]++
	}
	return items, tally[DeliveryQueued] == *b.Queued && tally[DeliveryRejected] == *b.Rejected && tally[DeliveryUnknown] == *b.Unknown
}

func itemDelivery(item receiptItem) (Delivery, bool) {
	switch {
	case item.Delivery == "CAPTURE_DELIVERY_QUEUED" && item.Code == failurePrefix+"UNSPECIFIED" && item.Retry == "CAPTURE_RETRY_NONE":
		return DeliveryQueued, true
	case item.Delivery == "CAPTURE_DELIVERY_REJECTED" && (item.Code == failurePrefix+"INVALID_EVENT" || item.Code == failurePrefix+"QUOTA_EXCEEDED") && item.Retry == retryAfterChange:
		return DeliveryRejected, true
	case item.Delivery == "CAPTURE_DELIVERY_UNKNOWN" && item.Code == failurePrefix+"PUBLISH_UNCERTAIN" && item.Retry == "CAPTURE_RETRY_SAME_MESSAGE_ID":
		return DeliveryUnknown, true
	}
	return "", false
}

func failureItems(f *receiptFailure, status, count int) ([]Item, bool) {
	code, prefixed := strings.CutPrefix(f.Code, failurePrefix)
	expected := failureStatus(code)
	delivery, retry := DeliveryRejected, retryAfterChange
	if expected == http.StatusTooManyRequests || expected == http.StatusServiceUnavailable {
		delivery, retry = DeliveryUnknown, retryBackoff
	}
	if !prefixed || expected == 0 || expected != status || f.Retry != retry {
		return nil, false
	}
	items := make([]Item, count)
	for i := range items {
		items[i] = Item{Delivery: delivery, Reason: strings.ToLower(code)}
	}
	return items, true
}

func failureStatus(code string) int {
	switch code {
	case "INVALID_REQUEST":
		return http.StatusBadRequest
	case "UNAUTHENTICATED":
		return http.StatusUnauthorized
	case "FORBIDDEN", "PROXY_SIGNATURE_INVALID", "PROXY_SIGNATURE_STALE":
		return http.StatusForbidden
	case "TOO_LARGE":
		return http.StatusRequestEntityTooLarge
	case "RATE_LIMITED":
		return http.StatusTooManyRequests
	case "DEPENDENCY_UNAVAILABLE":
		return http.StatusServiceUnavailable
	}
	return 0
}

func canonicalUUID(value string) bool {
	if len(value) != len(uuidPattern) || value == nilUUID {
		return false
	}
	for i := range len(uuidPattern) {
		c := value[i]
		if uuidPattern[i] == '-' {
			if c != '-' {
				return false
			}
			continue
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
