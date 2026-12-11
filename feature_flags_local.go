package anectico

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	localEvaluationSchemaVersion = 1
	localSnapshotBodyLimit       = 16 << 20
	maxSafeInteger               = 1<<53 - 1
	localPersonConditionType     = "person"
	localStructuredOperandError  = "unsupported_operand:structured"
	localOperatorExact           = "exact"
	localOperatorIsNot           = "is_not"
	localOperatorNotIn           = "not_in"
	localOperatorIContains       = "icontains"
)

type RefreshStatus string

const (
	RefreshStatusUpdated     RefreshStatus = "updated"
	RefreshStatusNotModified RefreshStatus = "not_modified"
)

var (
	ErrFlagSnapshotUnavailable  = errors.New("anectico: the local flag snapshot is not loaded")
	ErrFlagSnapshotStale        = errors.New("anectico: the local flag snapshot is older than its max age")
	ErrFlagInvalidVariant       = errors.New("anectico: the flag names a variant it does not define")
	ErrFlagUnsupportedCondition = errors.New("anectico: the flag uses a condition local evaluation does not support")
)

type LocalFlagsOption func(*localFlagsOptions)

type localFlagsOptions struct{}

type localFlagsConfig struct {
	Endpoint   string
	APIKey     string
	ProjectID  string
	HTTPClient *http.Client

	Capture func(ctx context.Context, event string, props map[string]any, distinctID string)

	Now func() time.Time
}

type localSnapshot struct {
	Flags               []localFeatureFlag `json:"flags"`
	SchemaVersion       uint32             `json:"schema_version"`
	SnapshotVersion     string             `json:"snapshot_version"`
	UpdatedAt           *time.Time         `json:"updated_at,omitempty"`
	MaxAgeSeconds       uint32             `json:"max_age_seconds"`
	ETag                string             `json:"etag"`
	ProjectID           string             `json:"project_id"`
	FeatureFlagVersions map[string]string  `json:"feature_flag_versions,omitempty"`
}

type localFeatureFlag struct {
	ID                string         `json:"id"`
	OrgID             string         `json:"org_id"`
	ProjectID         string         `json:"project_id"`
	Key               string         `json:"key"`
	Name              string         `json:"name"`
	Description       string         `json:"description"`
	Active            bool           `json:"active"`
	IsMultivariate    bool           `json:"is_multivariate"`
	DefaultValue      any            `json:"default_value"`
	DefaultPayload    any            `json:"default_payload"`
	Variants          []localVariant `json:"variants"`
	Filters           localFilterSet `json:"filters"`
	CreatedBy         string         `json:"created_by"`
	UpdatedBy         string         `json:"updated_by"`
	CreatedByAPIKeyID string         `json:"created_by_api_key_id"`
	UpdatedByAPIKeyID string         `json:"updated_by_api_key_id"`
	CreatedAt         *time.Time     `json:"created_at"`
	UpdatedAt         *time.Time     `json:"updated_at"`
}

type localVariant struct {
	Key               string  `json:"key"`
	Name              string  `json:"name"`
	RolloutPercentage float64 `json:"rollout_percentage"`
	Payload           any     `json:"payload"`
}

type localFilterSet struct {
	Groups []localFilterGroup `json:"groups"`
}

type localFilterGroup struct {
	Properties        []localPropertyCondition `json:"properties"`
	RolloutPercentage *float64                 `json:"rollout_percentage"`
	Variant           string                   `json:"variant"`
	BucketByGroupType string                   `json:"bucket_by_group_type"`
}

type localPropertyCondition struct {
	Key      string `json:"key"`
	Operator string `json:"operator"`
	Value    any    `json:"value"`
	Type     string `json:"type"`
}

type LocalEvaluation struct {
	Value           any
	Payload         json.RawMessage
	SnapshotVersion string
	Reason          EvaluationReason
	Err             error
}

type EvaluationReason string

const (
	EvaluationReasonMatched             EvaluationReason = "matched"
	EvaluationReasonDefault             EvaluationReason = "default"
	EvaluationReasonFlagNotFound        EvaluationReason = "flag_not_found"
	EvaluationReasonSnapshotUnavailable EvaluationReason = "snapshot_unavailable"
	EvaluationReasonSnapshotStale       EvaluationReason = "snapshot_stale"
	EvaluationReasonEvaluationError     EvaluationReason = "evaluation_error"
)

func localEvaluationError(code string) error {
	sentinel := ErrFlagUnsupportedCondition
	switch code {
	case "snapshot_unavailable":
		sentinel = ErrFlagSnapshotUnavailable
	case "snapshot_stale":
		sentinel = ErrFlagSnapshotStale
	case "distinct_id_required":
		sentinel = ErrDistinctIDRequired
	case "invalid_variant":
		sentinel = ErrFlagInvalidVariant
	}
	return fmt.Errorf("%w: %s", sentinel, code)
}

func localPayload(value any) json.RawMessage {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	return encoded
}

type LocalFlags struct {
	endpoint  string
	apiKey    string
	projectID string
	client    *http.Client
	capture   func(ctx context.Context, event string, props map[string]any, distinctID string)
	now       func() time.Time

	refreshMu   contextMutex
	mu          sync.RWMutex
	snapshot    *localSnapshot
	validatedAt time.Time
	exposed     *exposureSet
}

func newLocalFlags(cfg localFlagsConfig) (*LocalFlags, error) {
	if err := validateBaseEndpoint(cfg.Endpoint); err != nil {
		return nil, err
	}
	projectID, err := canonicalLocalProjectID(cfg.ProjectID)
	if err != nil {
		return nil, err
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: flagsDefaultTimeout}
	}
	client = withoutRedirects(client)
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &LocalFlags{
		endpoint: strings.TrimRight(cfg.Endpoint, "/"), apiKey: cfg.APIKey,
		projectID: projectID, client: client, capture: cfg.Capture, now: now,
		exposed: newExposureSet(),
	}, nil
}

func (f *LocalFlags) Refresh(ctx context.Context) (RefreshStatus, error) {
	if err := f.refreshMu.Lock(ctx); err != nil {
		return "", err
	}
	defer f.refreshMu.Unlock()

	query := url.Values{"project_id": []string{f.projectID}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		f.endpoint+"/api/v1/flags/local-evaluation?"+query.Encode(), http.NoBody)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-API-Key", f.apiKey)
	setSDKHeaders(req.Header)
	f.mu.RLock()
	if f.snapshot != nil {
		quoted, qErr := quoteLocalETag(f.snapshot.ETag)
		if qErr != nil {
			f.mu.RUnlock()
			return "", qErr
		}
		req.Header.Set("If-None-Match", quoted)
	}
	f.mu.RUnlock()

	resp, err := f.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotModified {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.snapshot == nil || strongLocalETag(resp.Header.Get("ETag")) != f.snapshot.ETag {
			return "", errors.New("local evaluation: invalid 304 validator")
		}
		f.validatedAt = f.now()
		return RefreshStatusNotModified, nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("local evaluation: unexpected status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, localSnapshotBodyLimit+1))
	if err != nil {
		return "", fmt.Errorf("local evaluation: read snapshot: %w", err)
	}
	if len(raw) > localSnapshotBodyLimit {
		return "", errors.New("local evaluation: snapshot exceeds 16 MiB")
	}
	var candidate localSnapshot
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&candidate); err != nil {
		return "", fmt.Errorf("local evaluation: decode snapshot: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return "", errors.New("local evaluation: snapshot must contain one JSON document")
	}
	if err := validateLocalSnapshot(&candidate, f.projectID); err != nil {
		return "", err
	}
	if strongLocalETag(resp.Header.Get("ETag")) != candidate.ETag {
		return "", errors.New("local evaluation: response ETag does not match snapshot")
	}
	f.mu.Lock()
	f.snapshot = &candidate
	f.validatedAt = f.now()
	f.mu.Unlock()
	return RefreshStatusUpdated, nil
}

func (f *LocalFlags) Evaluate(ctx context.Context, key, distinctID string, opts DecideOptions) LocalEvaluation {
	properties := opts.PersonProperties
	f.mu.RLock()
	if f.snapshot == nil || f.validatedAt.IsZero() {
		f.mu.RUnlock()
		return LocalEvaluation{Reason: EvaluationReasonSnapshotUnavailable, Err: localEvaluationError("snapshot_unavailable")}
	}
	version := f.snapshot.SnapshotVersion
	if elapsed := f.now().Sub(f.validatedAt); elapsed > time.Duration(f.snapshot.MaxAgeSeconds)*time.Second {
		f.mu.RUnlock()
		return LocalEvaluation{SnapshotVersion: version, Reason: EvaluationReasonSnapshotStale, Err: localEvaluationError("snapshot_stale")}
	}
	if distinctID == "" {
		f.mu.RUnlock()
		return LocalEvaluation{SnapshotVersion: version, Reason: EvaluationReasonEvaluationError, Err: localEvaluationError("distinct_id_required")}
	}
	for i := range f.snapshot.Flags {
		if f.snapshot.Flags[i].Key != key {
			continue
		}
		result := evaluateLocalFlag(f.snapshot.Flags[i], distinctID, properties, version)
		definitionVersion := f.snapshot.FeatureFlagVersions[key]
		f.mu.RUnlock()
		if (result.Reason == EvaluationReasonMatched || result.Reason == EvaluationReasonDefault) && result.Value != nil {
			f.emitLocal(ctx, key, result.Value, distinctID, version, definitionVersion)
		}
		return result
	}
	f.mu.RUnlock()
	return LocalEvaluation{SnapshotVersion: version, Reason: EvaluationReasonFlagNotFound}
}

func (f *LocalFlags) emitLocal(
	ctx context.Context, key string, response any, distinctID, snapshotVersion, definitionVersion string,
) {
	if f.capture == nil {
		return
	}
	dedup := exposureKey(distinctID, key, definitionVersion, "local", response)
	if !f.exposed.add(dedup) {
		return
	}
	func() {
		defer func() {
			if recover() != nil {
				f.exposed.remove(dedup)
			}
		}()
		properties := map[string]any{
			"$feature_flag":                  key,
			"$feature_flag_response":         response,
			"$feature_flag_evaluation":       "local",
			"$feature_flag_snapshot_version": snapshotVersion,
		}
		if definitionVersion != "" {
			properties["$feature_flag_version"] = definitionVersion
		}
		f.capture(ctx, "$feature_flag_called", properties, distinctID)
	}()
}

func evaluateLocalFlag(flag localFeatureFlag, distinctID string, properties map[string]any, version string) LocalEvaluation {
	for _, group := range flag.Filters.Groups {
		matched, evaluationErr := matchLocalGroup(flag.Key, distinctID, group, properties)
		if evaluationErr != "" {
			return LocalEvaluation{SnapshotVersion: version, Reason: EvaluationReasonEvaluationError, Err: localEvaluationError(evaluationErr)}
		}
		if !matched {
			continue
		}
		if !flag.IsMultivariate {
			return LocalEvaluation{Value: true, Payload: localPayload(flag.DefaultPayload), SnapshotVersion: version, Reason: EvaluationReasonMatched}
		}
		variantKey := group.Variant
		if variantKey == "" {
			variantKey = chooseLocalVariant(flag.Key, distinctID, flag.Variants)
		}
		for _, variant := range flag.Variants {
			if variant.Key == variantKey {
				return LocalEvaluation{Value: variant.Key, Payload: localPayload(variant.Payload), SnapshotVersion: version, Reason: EvaluationReasonMatched}
			}
		}
		return LocalEvaluation{SnapshotVersion: version, Reason: EvaluationReasonEvaluationError, Err: localEvaluationError("invalid_variant")}
	}
	return LocalEvaluation{
		Value: flag.DefaultValue, Payload: localPayload(flag.DefaultPayload), SnapshotVersion: version, Reason: EvaluationReasonDefault,
	}
}

var localOperators = map[string]bool{
	localOperatorExact: true, localOperatorIsNot: true, "in": true, localOperatorNotIn: true, localOperatorIContains: true,
	"gt": true, "lt": true, "is_set": true, "is_not_set": true, "in_cohort": true,
}

func matchLocalGroup(flagKey, distinctID string, group localFilterGroup, properties map[string]any) (bool, string) {
	if group.BucketByGroupType != "" {
		return false, "unsupported_target:group"
	}
	for _, condition := range group.Properties {
		conditionType := condition.Type
		if conditionType == "" {
			conditionType = localPersonConditionType
		}
		if !localOperators[condition.Operator] {
			return false, "unsupported_operator:" + condition.Operator
		}
		if conditionType == "cohort" || condition.Operator == "in_cohort" {
			return false, "unsupported_target:cohort"
		}
		if conditionType == "group" {
			return false, "unsupported_target:group"
		}
		if conditionType != localPersonConditionType {
			return false, "unsupported_target:" + conditionType
		}
		if operandErr := localOperandError(condition, properties); operandErr != "" {
			return false, operandErr
		}
	}
	for _, condition := range group.Properties {
		actual, present := properties[condition.Key]
		if !matchLocalValue(condition.Operator, actual, present, condition.Value) {
			return false, ""
		}
	}
	percentage := 100.0
	if group.RolloutPercentage != nil {
		percentage = *group.RolloutPercentage
	}
	return percentage >= 100 || bucket(flagKey, distinctID, "") < percentage/100, ""
}

func matchLocalValue(operator string, actual any, present bool, expected any) bool {
	switch operator {
	case "is_set":
		return present
	case "is_not_set":
		return !present
	case localOperatorIsNot:
		return !present || localScalar(actual) != localScalar(expected)
	case localOperatorNotIn:
		return !present || !localInList(actual, expected)
	}
	if !present {
		return false
	}
	switch operator {
	case localOperatorExact:
		return localScalar(actual) == localScalar(expected)
	case "in":
		return localInList(actual, expected)
	case localOperatorIContains:
		return strings.Contains(localASCIIFold(localScalar(actual)), localASCIIFold(localScalar(expected)))
	case "gt", "lt":
		left, leftOK := localFiniteNumber(actual)
		right, rightOK := localFiniteNumber(expected)
		if !leftOK || !rightOK {
			return false
		}
		if operator == "gt" {
			return left > right
		}
		return left < right
	default:
		return false
	}
}

func chooseLocalVariant(flagKey, distinctID string, variants []localVariant) string {
	if len(variants) == 0 {
		return ""
	}
	value, cumulative := bucket(flagKey, distinctID, "variant"), 0.0
	for _, variant := range variants {
		cumulative += variant.RolloutPercentage / 100
		if value < cumulative {
			return variant.Key
		}
	}
	return variants[len(variants)-1].Key
}

func localInList(actual, expected any) bool {
	items, ok := expected.([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		if localScalar(actual) == localScalar(item) {
			return true
		}
	}
	return false
}

func localScalar(value any) string {
	switch typed := value.(type) {
	case nil:
		return "<nil>"
	case string:
		return typed
	case bool:
		return strconv.FormatBool(typed)
	case float64:
		return localNumberText(typed)
	case float32:
		return localNumberText(float64(typed))
	case int:
		return strconv.Itoa(typed)
	case int8, int16, int32, int64:
		return fmt.Sprint(typed)
	case uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(typed)
	default:
		return ""
	}
}

func localNumberText(number float64) string {
	if number == 0 {
		return "0"
	}
	return strconv.FormatFloat(number, 'f', -1, 64)
}

var localDecimal = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$`)

func localFiniteNumber(value any) (float64, bool) {
	var number float64
	switch typed := value.(type) {
	case float64:
		number = typed
	case float32:
		number = float64(typed)
	case int:
		number = float64(typed)
	case int8:
		number = float64(typed)
	case int16:
		number = float64(typed)
	case int32:
		number = float64(typed)
	case int64:
		number = float64(typed)
	case uint:
		number = float64(typed)
	case uint8:
		number = float64(typed)
	case uint16:
		number = float64(typed)
	case uint32:
		number = float64(typed)
	case uint64:
		number = float64(typed)
	case string:
		text := strings.TrimSpace(typed)
		if !localDecimal.MatchString(text) {
			return 0, false
		}
		parsed, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return 0, false
		}
		number = parsed
	default:
		return 0, false
	}
	return number, !math.IsNaN(number) && !math.IsInf(number, 0) && math.Abs(number) <= maxSafeInteger
}

func localOperandError(condition localPropertyCondition, properties map[string]any) string {
	actual, present := properties[condition.Key]
	structured := func(value any) bool {
		if value == nil {
			return false
		}
		kind := reflect.TypeOf(value).Kind()
		return kind == reflect.Map || kind == reflect.Slice || kind == reflect.Array || kind == reflect.Struct
	}
	switch condition.Operator {
	case localOperatorExact, localOperatorIsNot, localOperatorIContains, "gt", "lt":
		if structured(condition.Value) || (present && structured(actual)) {
			return localStructuredOperandError
		}
	case "in", localOperatorNotIn:
		items, ok := condition.Value.([]any)
		if !ok || (present && structured(actual)) {
			return localStructuredOperandError
		}
		for _, item := range items {
			if structured(item) {
				return localStructuredOperandError
			}
		}
	}
	switch condition.Operator {
	case localOperatorExact, localOperatorIsNot, localOperatorIContains, "gt", "lt", "in", localOperatorNotIn:
		if localUnsafeNumber(condition.Value) || (present && localUnsafeNumber(actual)) {
			return "unsupported_operand:number"
		}
	}
	if (condition.Operator == "gt" || condition.Operator == "lt") &&
		(localUnsafeNumericString(condition.Value) || (present && localUnsafeNumericString(actual))) {
		return "unsupported_operand:number"
	}
	return ""
}

func localASCIIFold(value string) string {
	folded := []byte(value)
	for i, char := range folded {
		if char >= 'A' && char <= 'Z' {
			folded[i] = char + ('a' - 'A')
		}
	}
	return string(folded)
}

func localUnsafeNumber(value any) bool {
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			if localUnsafeNumber(item) {
				return true
			}
		}
		return false
	case float64:
		return math.IsNaN(typed) || math.IsInf(typed, 0) || math.Abs(typed) > maxSafeInteger
	case float32:
		value64 := float64(typed)
		return math.IsNaN(value64) || math.IsInf(value64, 0) || math.Abs(value64) > maxSafeInteger
	case int:
		return int64(typed) > maxSafeInteger || int64(typed) < -maxSafeInteger
	case int8, int16, int32:
		return false
	case int64:
		return typed > maxSafeInteger || typed < -maxSafeInteger
	case uint:
		return uint64(typed) > maxSafeInteger
	case uint8, uint16, uint32:
		return false
	case uint64:
		return typed > maxSafeInteger
	default:
		return false
	}
}

func localUnsafeNumericString(value any) bool {
	text, ok := value.(string)
	if !ok {
		return false
	}
	text = strings.TrimSpace(text)
	if !localDecimal.MatchString(text) {
		return false
	}
	number, err := strconv.ParseFloat(text, 64)
	return err != nil || math.IsNaN(number) || math.IsInf(number, 0) || math.Abs(number) > maxSafeInteger
}

func validateLocalSnapshot(snapshot *localSnapshot, projectID string) error {
	if snapshot.SchemaVersion != localEvaluationSchemaVersion {
		return errors.New("local evaluation: unsupported schema version")
	}
	if snapshot.ProjectID != projectID {
		return errors.New("local evaluation: project mismatch")
	}
	if snapshot.SnapshotVersion == "" || snapshot.ETag != snapshot.SnapshotVersion {
		return errors.New("local evaluation: invalid snapshot version or ETag")
	}
	if snapshot.MaxAgeSeconds == 0 {
		return errors.New("local evaluation: invalid max age")
	}
	seen := make(map[string]bool, len(snapshot.Flags))
	for i := range snapshot.Flags {
		if err := validateLocalFlag(snapshot.Flags[i], snapshot.ProjectID, seen); err != nil {
			return err
		}
	}
	return nil
}

func validateLocalFlag(flag localFeatureFlag, projectID string, seen map[string]bool) error {
	if flag.Key == "" || seen[flag.Key] {
		return errors.New("local evaluation: invalid or duplicate flag key")
	}
	if flag.ProjectID != "" && flag.ProjectID != projectID {
		return errors.New("local evaluation: flag project mismatch")
	}
	seen[flag.Key] = true
	if !flag.Active {
		return errors.New("local evaluation: invalid active flag")
	}
	if flag.IsMultivariate {
		fallback, ok := flag.DefaultValue.(string)
		if !ok {
			return errors.New("local evaluation: invalid multivariate default")
		}
		keys, total := map[string]bool{}, 0.0
		for _, variant := range flag.Variants {
			if variant.Key == "" || keys[variant.Key] || !validLocalPercentage(variant.RolloutPercentage) {
				return errors.New("local evaluation: invalid variant")
			}
			keys[variant.Key] = true
			total += variant.RolloutPercentage
		}
		if math.Abs(total-100) > 0.0001 || !keys[fallback] {
			return errors.New("local evaluation: invalid variant allocation")
		}
	} else if flag.DefaultValue != nil {
		if _, ok := flag.DefaultValue.(bool); !ok {
			return errors.New("local evaluation: invalid boolean default")
		}
	}
	for _, group := range flag.Filters.Groups {
		if group.RolloutPercentage != nil && (*group.RolloutPercentage < 0 || *group.RolloutPercentage > 100 || math.IsNaN(*group.RolloutPercentage)) {
			return errors.New("local evaluation: invalid rollout percentage")
		}
		for _, condition := range group.Properties {
			if condition.Key == "" || condition.Operator == "" ||
				(condition.Type != "" && condition.Type != localPersonConditionType && condition.Type != "cohort" && condition.Type != "group") {
				return errors.New("local evaluation: invalid condition")
			}
		}
	}
	return nil
}

func canonicalLocalProjectID(value string) (string, error) {
	parsed, err := uuid.Parse(value)
	if err != nil || parsed == uuid.Nil || parsed.String() != value {
		return "", errors.New("local evaluation: project ID must be a canonical UUID")
	}
	return value, nil
}

func quoteLocalETag(value string) (string, error) {
	if !validLocalETag(value) {
		return "", errors.New("local evaluation: invalid ETag")
	}
	return `"` + value + `"`, nil
}

func strongLocalETag(value string) string {
	value = strings.TrimSpace(value)
	if strings.HasPrefix(value, "W/") || len(value) < 2 || value[0] != '"' || value[len(value)-1] != '"' {
		return ""
	}
	opaque := value[1 : len(value)-1]
	if !validLocalETag(opaque) {
		return ""
	}
	return opaque
}

func validLocalETag(value string) bool {
	for _, c := range []byte(value) {
		if c <= 0x20 || c == 0x7f || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

func validLocalPercentage(value float64) bool { return value >= 0 && value <= 100 }

func (c *Client) NewLocalFlags(projectID string, opts ...LocalFlagsOption) (*LocalFlags, error) {
	var options localFlagsOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if c.cfg.flagsAPIKey == "" {
		return nil, fmt.Errorf("%w: local flags need WithFlagsAPIKey", ErrNotConfigured)
	}
	flags, err := newLocalFlags(localFlagsConfig{
		Endpoint:   c.cfg.endpoint,
		APIKey:     c.cfg.flagsAPIKey,
		ProjectID:  projectID,
		HTTPClient: c.cfg.httpClient,
		Capture:    c.exposureCapture,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return flags, nil
}

func (c *Client) exposureCapture(ctx context.Context, event string, properties map[string]any, distinctID string) {
	if c.analytics == nil {
		return
	}
	if _, err := c.Capture(ctx, event, properties, WithDistinctID(distinctID)); err != nil {
		c.diagnostics.Debug("anectico: flag exposure not captured", "error", err.Error())
	}
}

const maxExposures = 100_000

type exposureSet struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func exposureKey(distinctID, key, definitionVersion, mode string, value any) string {
	return fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%T:%v", distinctID, key, definitionVersion, mode, value, value)
}

func newExposureSet() *exposureSet { return &exposureSet{seen: map[string]struct{}{}} }

func (e *exposureSet) add(key string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.seen[key]; ok {
		return false
	}
	if len(e.seen) >= maxExposures {
		clear(e.seen)
	}
	e.seen[key] = struct{}{}
	return true
}

func (e *exposureSet) remove(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.seen, key)
}
