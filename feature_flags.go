package anectico

import (
	"bytes"
	"context"
	"crypto/sha1" //nolint:gosec // stable cross-language bucketing hash, NOT security
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"time"
)

const (
	flagsMaxBucketHex   = 0xFFFFFFFFFFFFFFF
	flagsDefaultTimeout = 10 * time.Second
	decidePath          = "/api/v1/decide"
	flagCalledEvent     = "$feature_flag_called"
)

func bucket(flagKey, distinctID, salt string) float64 {
	input := flagKey + "." + distinctID
	if salt != "" {
		input += "." + salt
	}
	sum := sha1.Sum([]byte(input)) //nolint:gosec // see import note
	v, err := strconv.ParseUint(hex.EncodeToString(sum[:])[:15], 16, 64)
	if err != nil {
		return 0
	}
	return float64(v) / float64(flagsMaxBucketHex)
}

type DecideOptions struct {
	PersonProperties map[string]any
	Groups           map[string]string
}

type Flags struct {
	client  *Client
	http    *http.Client
	exposed *exposureSet
}

type Decisions struct {
	flags      *Flags
	distinctID string
	values     map[string]any
	payloads   map[string]json.RawMessage
	versions   map[string]string
	hadErrors  bool
}

type decideResponse struct {
	FeatureFlags         map[string]any             `json:"feature_flags"`
	FeatureFlagPayloads  map[string]json.RawMessage `json:"feature_flag_payloads"`
	ErrorsWhileComputing bool                       `json:"errors_while_computing_flags"`
	FeatureFlagVersions  map[string]string          `json:"feature_flag_versions"`
}

func newFlags(c *Client) *Flags {
	client := c.cfg.httpClient
	if client == nil {
		client = &http.Client{Timeout: flagsDefaultTimeout}
	}
	return &Flags{client: c, http: withoutRedirects(client), exposed: newExposureSet()}
}

func (c *Client) Flags() *Flags { return c.flags }

func (f *Flags) Decide(ctx context.Context, distinctID string, opts DecideOptions) (*Decisions, error) {
	if f.client.cfg.flagsAPIKey == "" {
		return nil, fmt.Errorf("%w: Decide needs WithFlagsAPIKey", ErrNotConfigured)
	}
	if f.client.shutdown.Load() {
		return nil, ErrShutdown
	}
	if distinctID == "" {
		return nil, ErrDistinctIDRequired
	}
	groups := cleanGroups(opts.Groups)
	if scoped, ok := GroupsFromContext(ctx); ok && groups == nil {
		groups = scoped
	}
	payload := map[string]any{"distinct_id": distinctID}
	if len(opts.PersonProperties) > 0 {
		payload["person_properties"] = opts.PersonProperties
	}
	if len(groups) > 0 {
		payload["groups"] = groups
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("decide: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.client.cfg.endpoint+decidePath, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("decide: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", f.client.cfg.flagsAPIKey)
	setSDKHeaders(req.Header)
	resp, err := f.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("decide: %w", redactKey(err, f.client.cfg.flagsAPIKey))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("decide: unexpected status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, localSnapshotBodyLimit+1))
	if err != nil {
		return nil, fmt.Errorf("decide: read response: %w", err)
	}
	if len(raw) > localSnapshotBodyLimit {
		return nil, errors.New("decide: response exceeds 16 MiB")
	}
	var decoded *decideResponse
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("decide: decode response: %w", err)
	}
	if decoded == nil {
		return nil, errors.New("decide: response must be an object")
	}
	for _, value := range decoded.FeatureFlags {
		switch value.(type) {
		case bool, string:
		default:
			return nil, errors.New("decide: flag value must be a boolean or string")
		}
	}
	d := &Decisions{
		flags:      f,
		distinctID: distinctID,
		values:     maps.Clone(decoded.FeatureFlags),
		payloads:   make(map[string]json.RawMessage, len(decoded.FeatureFlagPayloads)),
		versions:   maps.Clone(decoded.FeatureFlagVersions),
		hadErrors:  decoded.ErrorsWhileComputing,
	}
	if d.values == nil {
		d.values = map[string]any{}
	}
	for key, value := range decoded.FeatureFlagPayloads {
		if len(value) > 0 && string(value) != "null" {
			d.payloads[key] = append(json.RawMessage(nil), value...)
		}
	}
	return d, nil
}

func (d *Decisions) Value(key string) (any, bool) {
	value, ok := d.values[key]
	if ok {
		d.expose(key, value)
	}
	return value, ok
}

func (d *Decisions) IsEnabled(key string) bool {
	value, _ := d.Value(key)
	switch v := value.(type) {
	case bool:
		return v
	case string:
		return v != ""
	default:
		return false
	}
}

func (d *Decisions) Payload(key string) json.RawMessage {
	payload, ok := d.payloads[key]
	if !ok {
		return nil
	}
	return append(json.RawMessage(nil), payload...)
}

func (d *Decisions) All() map[string]any {
	return maps.Clone(d.values)
}

func (d *Decisions) HadErrors() bool { return d.hadErrors }

func (d *Decisions) expose(key string, value any) {
	f := d.flags
	if f.client.analytics == nil {
		return
	}
	version := d.versions[key]
	dedup := exposureKey(d.distinctID, key, version, "remote", value)
	if !f.exposed.add(dedup) {
		return
	}
	properties := map[string]any{"$feature_flag": key, "$feature_flag_response": value}
	if version != "" {
		properties["$feature_flag_version"] = version
	}
	_, err := f.client.Capture(context.Background(), flagCalledEvent, properties, WithDistinctID(d.distinctID))
	if err != nil {
		f.exposed.remove(dedup)
		f.client.diagnostics.Debug("anectico: flag exposure not captured", "error", err.Error())
	}
}
