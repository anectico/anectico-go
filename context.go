package anectico

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	contextAssemblyEvent   = "anectico.context.assembly"
	contextCompactionEvent = "anectico.context.compaction"
	contextCacheEvent      = "anectico.context.cache"

	contextSourcesMaxEntries = 64
	contextSourcesMaxBytes   = 8 * 1024
	contextIdentifierMax     = 128
	contextCodeMax           = 64
	contextSHA256Length      = 64
)

type contextSourceKind string

type contextSensitivity string

type contextVisibility string

type contextOverflow string

type compactionTrigger string

type compactionStrategy string

type ContextCacheProvider string

const (
	ContextCacheProviderAnthropic ContextCacheProvider = "anthropic"
	ContextCacheProviderOpenAI    ContextCacheProvider = "openai"
	ContextCacheProviderGemini    ContextCacheProvider = "gemini"
	ContextCacheProviderADK       ContextCacheProvider = "adk"
	ContextCacheProviderCustom    ContextCacheProvider = "custom"
)

type ContextCacheOutcome string

const (
	ContextCacheOutcomeHit     ContextCacheOutcome = "hit"
	ContextCacheOutcomeMiss    ContextCacheOutcome = "miss"
	ContextCacheOutcomeWrite   ContextCacheOutcome = "write"
	ContextCacheOutcomeRefresh ContextCacheOutcome = "refresh"
	ContextCacheOutcomeExpire  ContextCacheOutcome = "expire"
)

type contextSource struct {
	Kind        contextSourceKind  `json:"kind"`
	ID          string             `json:"id"`
	Version     string             `json:"version,omitempty"`
	SHA256      string             `json:"sha256,omitempty"`
	Owner       string             `json:"owner,omitempty"`
	Sensitivity contextSensitivity `json:"sensitivity"`
	Tokens      int64              `json:"tokens"`
	Position    int64              `json:"position"`
	Visibility  contextVisibility  `json:"visibility"`
	Reason      string             `json:"reason,omitempty"`
}

type contextAssembly struct {
	BudgetTokens         int64
	ReservedOutputTokens int64
	AssembledTokens      int64
	Overflow             contextOverflow
	AssemblySHA256       string
	Sources              []contextSource
}

type contextCompaction struct {
	Trigger               compactionTrigger
	Strategy              compactionStrategy
	ThresholdTokens       int64
	RetainedOverlapTokens int64
	SummarizerModel       string
	SummarizerVersion     string
	BeforeTokens          int64
	AfterTokens           int64
	BeforeSHA256          string
	AfterSHA256           string
	RemovedSourceIDs      []string
}

type ContextCache struct {
	Provider      ContextCacheProvider
	KeySHA256     string
	ConfigVersion string
	Outcome       ContextCacheOutcome
	TTL           *time.Duration
	ReusedTokens  *int64
	LatencySaved  *time.Duration
	CostSavedUSD  *float64
}

const nanosPerUSD = 1e9

func durationIn(value *time.Duration, unit time.Duration) (int64, error) {
	if *value < 0 {
		return 0, fmt.Errorf("must be non-negative")
	}
	count := int64(*value / unit)
	if !validContextUint32(count) {
		return 0, fmt.Errorf("must fit uint32")
	}
	return count, nil
}

func costSavedNanos(usd float64) (int64, error) {
	if math.IsNaN(usd) || math.IsInf(usd, 0) || usd < 0 || usd > math.MaxInt64/nanosPerUSD {
		return 0, fmt.Errorf("must be a finite non-negative amount")
	}
	return int64(math.Round(usd * nanosPerUSD)), nil
}

func optionalContextCacheCounts(value ContextCache) (ttlSeconds, latencySavedMS, costNanos *int64, err error) {
	if value.TTL != nil {
		seconds, convErr := durationIn(value.TTL, time.Second)
		if convErr != nil {
			return nil, nil, nil, fmt.Errorf("context cache TTL %w", convErr)
		}
		ttlSeconds = &seconds
	}
	if value.LatencySaved != nil {
		millis, convErr := durationIn(value.LatencySaved, time.Millisecond)
		if convErr != nil {
			return nil, nil, nil, fmt.Errorf("context cache LatencySaved %w", convErr)
		}
		latencySavedMS = &millis
	}
	if value.CostSavedUSD != nil {
		nanos, convErr := costSavedNanos(*value.CostSavedUSD)
		if convErr != nil {
			return nil, nil, nil, fmt.Errorf("context cache CostSavedUSD %w", convErr)
		}
		costNanos = &nanos
	}
	return ttlSeconds, latencySavedMS, costNanos, nil
}

func contextAssemblyAttributes(value contextAssembly) ([]attribute.KeyValue, error) {
	if !validContextUint32(value.BudgetTokens) || !validContextUint32(value.ReservedOutputTokens) ||
		!validContextUint32(value.AssembledTokens) {
		return nil, fmt.Errorf("context assembly token counts must fit uint32")
	}
	if !validContextOverflow(string(value.Overflow)) {
		return nil, fmt.Errorf("invalid context assembly overflow %q", string(value.Overflow))
	}
	if len(value.Sources) > contextSourcesMaxEntries {
		return nil, fmt.Errorf("context assembly has more than %d sources", contextSourcesMaxEntries)
	}
	for i := range value.Sources {
		if err := validateContextSource(value.Sources[i]); err != nil {
			return nil, fmt.Errorf("invalid context source %d: %w", i, err)
		}
	}
	assemblySHA256 := computeContextAssemblySHA256(value.Sources)
	if value.AssemblySHA256 != "" && value.AssemblySHA256 != assemblySHA256 {
		return nil, fmt.Errorf("context assembly sha256 does not match sources")
	}
	sources := value.Sources
	if sources == nil {
		sources = []contextSource{}
	}
	encoded, err := json.Marshal(sources)
	if err != nil {
		return nil, fmt.Errorf("encode context sources: %w", err)
	}
	if len(encoded) > contextSourcesMaxBytes {
		return nil, fmt.Errorf("context sources JSON exceeds %d bytes", contextSourcesMaxBytes)
	}
	return []attribute.KeyValue{
		attribute.Int64("anectico.context.budget_tokens", value.BudgetTokens),
		attribute.Int64("anectico.context.reserved_output_tokens", value.ReservedOutputTokens),
		attribute.Int64("anectico.context.assembled_tokens", value.AssembledTokens),
		attribute.String("anectico.context.overflow", string(value.Overflow)),
		attribute.String("anectico.context.assembly_sha256", assemblySHA256),
		attribute.String("anectico.context.sources", string(encoded)),
	}, nil
}

func computeContextAssemblySHA256(sources []contextSource) string {
	ordered := append([]contextSource(nil), sources...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Position < ordered[j].Position
	})

	var preimage strings.Builder
	for i := range ordered {
		preimage.WriteString(strconv.FormatInt(ordered[i].Position, 10))
		preimage.WriteByte('\t')
		preimage.WriteString(ordered[i].ID)
		preimage.WriteByte('\t')
		preimage.WriteString(string(ordered[i].Visibility))
		preimage.WriteByte('\n')
	}
	digest := sha256.Sum256([]byte(preimage.String()))
	return fmt.Sprintf("%x", digest)
}

func validateContextSource(source contextSource) error {
	if !validContextSourceKind(string(source.Kind)) {
		return fmt.Errorf("invalid kind %q", string(source.Kind))
	}
	if !validContextIdentifier(source.ID, contextIdentifierMax) {
		return fmt.Errorf("invalid id")
	}
	if source.Version != "" && !validContextIdentifier(source.Version, contextCodeMax) {
		return fmt.Errorf("invalid version")
	}
	if source.SHA256 != "" && !validContextSHA256(source.SHA256) {
		return fmt.Errorf("invalid sha256")
	}
	if source.Owner != "" && !validContextIdentifier(source.Owner, contextCodeMax) {
		return fmt.Errorf("invalid owner")
	}
	if !validContextSensitivity(string(source.Sensitivity)) {
		return fmt.Errorf("invalid sensitivity %q", string(source.Sensitivity))
	}
	if !validContextUint32(source.Tokens) {
		return fmt.Errorf("tokens must fit uint32")
	}
	if source.Position < 0 || source.Position > math.MaxUint16 {
		return fmt.Errorf("position must fit uint16")
	}
	if !validContextVisibility(string(source.Visibility)) {
		return fmt.Errorf("invalid visibility %q", string(source.Visibility))
	}
	if source.Reason != "" && !validContextIdentifier(source.Reason, contextCodeMax) {
		return fmt.Errorf("invalid reason")
	}
	if string(source.Kind) == "memory" && !validLowerContextSHA256(source.ID) {
		return fmt.Errorf("memory id must be a memory item key")
	}
	return nil
}

func contextCompactionAttributes(value contextCompaction) ([]attribute.KeyValue, error) {
	if !validContextCompactionTrigger(string(value.Trigger)) {
		return nil, fmt.Errorf("invalid context compaction trigger %q", string(value.Trigger))
	}
	if !validContextCompactionStrategy(string(value.Strategy)) {
		return nil, fmt.Errorf("invalid context compaction strategy %q", string(value.Strategy))
	}
	if !validContextUint32(value.ThresholdTokens) || !validContextUint32(value.RetainedOverlapTokens) ||
		!validContextUint32(value.BeforeTokens) || !validContextUint32(value.AfterTokens) {
		return nil, fmt.Errorf("context compaction token counts must fit uint32")
	}
	if value.AfterTokens > value.BeforeTokens {
		return nil, fmt.Errorf("context compaction after tokens cannot exceed before tokens")
	}
	if value.SummarizerModel != "" && !validContextIdentifier(value.SummarizerModel, contextIdentifierMax) {
		return nil, fmt.Errorf("invalid context compaction summarizer model")
	}
	if value.SummarizerVersion != "" && !validContextIdentifier(value.SummarizerVersion, contextCodeMax) {
		return nil, fmt.Errorf("invalid context compaction summarizer version")
	}
	if !validContextSHA256(value.BeforeSHA256) || !validContextSHA256(value.AfterSHA256) {
		return nil, fmt.Errorf("invalid context compaction sha256")
	}
	if len(value.RemovedSourceIDs) > contextSourcesMaxEntries {
		return nil, fmt.Errorf("context compaction has more than %d removed source ids", contextSourcesMaxEntries)
	}
	for i := range value.RemovedSourceIDs {
		if !validContextIdentifier(value.RemovedSourceIDs[i], contextIdentifierMax) {
			return nil, fmt.Errorf("invalid removed source id %d", i)
		}
	}
	removed := value.RemovedSourceIDs
	if removed == nil {
		removed = []string{}
	}
	encoded, err := json.Marshal(removed)
	if err != nil {
		return nil, fmt.Errorf("encode removed context source ids: %w", err)
	}
	if len(encoded) > contextSourcesMaxBytes {
		return nil, fmt.Errorf("removed context source ids JSON exceeds %d bytes", contextSourcesMaxBytes)
	}
	attributes := []attribute.KeyValue{
		attribute.String("anectico.context.compaction.trigger", string(value.Trigger)),
		attribute.String("anectico.context.compaction.strategy", string(value.Strategy)),
		attribute.Int64("anectico.context.compaction.threshold_tokens", value.ThresholdTokens),
		attribute.Int64("anectico.context.compaction.retained_overlap_tokens", value.RetainedOverlapTokens),
		attribute.Int64("anectico.context.compaction.before_tokens", value.BeforeTokens),
		attribute.Int64("anectico.context.compaction.after_tokens", value.AfterTokens),
		attribute.String("anectico.context.compaction.before_sha256", value.BeforeSHA256),
		attribute.String("anectico.context.compaction.after_sha256", value.AfterSHA256),
		attribute.String("anectico.context.compaction.removed_source_ids", string(encoded)),
	}
	if value.SummarizerModel != "" {
		attributes = append(attributes, attribute.String("anectico.context.compaction.summarizer_model", value.SummarizerModel))
	}
	if value.SummarizerVersion != "" {
		attributes = append(attributes, attribute.String("anectico.context.compaction.summarizer_version", value.SummarizerVersion))
	}
	return attributes, nil
}

func contextCacheAttributes(value ContextCache) ([]attribute.KeyValue, error) {
	if !validContextCacheProvider(string(value.Provider)) {
		return nil, fmt.Errorf("invalid context cache provider %q", string(value.Provider))
	}
	if value.KeySHA256 != "" && !validContextSHA256(value.KeySHA256) {
		return nil, fmt.Errorf("invalid context cache key sha256")
	}
	if value.ConfigVersion != "" && !validContextIdentifier(value.ConfigVersion, contextCodeMax) {
		return nil, fmt.Errorf("invalid context cache config version")
	}
	if !validContextCacheOutcome(string(value.Outcome)) {
		return nil, fmt.Errorf("invalid context cache outcome %q", string(value.Outcome))
	}
	if value.ReusedTokens != nil && !validContextUint32(*value.ReusedTokens) {
		return nil, fmt.Errorf("context cache reused tokens must fit uint32")
	}
	ttlSeconds, latencySavedMS, costNanos, err := optionalContextCacheCounts(value)
	if err != nil {
		return nil, err
	}
	attributes := []attribute.KeyValue{
		attribute.String("anectico.context.cache.provider", string(value.Provider)),
		attribute.String("anectico.context.cache.outcome", string(value.Outcome)),
	}
	if value.KeySHA256 != "" {
		attributes = append(attributes, attribute.String("anectico.context.cache.key_sha256", value.KeySHA256))
	}
	if value.ConfigVersion != "" {
		attributes = append(attributes, attribute.String("anectico.context.cache.config_version", value.ConfigVersion))
	}
	optionalAttributes := []struct {
		key   string
		value *int64
	}{
		{"anectico.context.cache.ttl_seconds", ttlSeconds},
		{"anectico.context.cache.reused_tokens", value.ReusedTokens},
		{"anectico.context.cache.latency_saved_ms", latencySavedMS},
		{"anectico.context.cache.cost_saved_nanos", costNanos},
	}
	for _, item := range optionalAttributes {
		if item.value != nil {
			attributes = append(attributes, attribute.Int64(item.key, *item.value))
		}
	}
	return attributes, nil
}

func (r *AgentRun) recordContextEvent(
	ctx context.Context,
	eventName string,
	attributes []attribute.KeyValue,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return fmt.Errorf("agent run already ended")
	}
	span := trace.SpanFromContext(ctx)
	if err := activeModelSpan(r, span); err != nil {
		return err
	}
	span.AddEvent(eventName, trace.WithAttributes(attributes...))
	return nil
}

func (r *AgentRun) recordContextAssembly(ctx context.Context, value contextAssembly) error {
	attributes, err := contextAssemblyAttributes(value)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return r.recordContextEvent(ctx, contextAssemblyEvent, attributes)
}

func (r *AgentRun) recordContextCompaction(ctx context.Context, value contextCompaction) error {
	attributes, err := contextCompactionAttributes(value)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return r.recordContextEvent(ctx, contextCompactionEvent, attributes)
}

func (r *AgentRun) recordContextCache(ctx context.Context, value ContextCache) error {
	attributes, err := contextCacheAttributes(value)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return r.recordContextEvent(ctx, contextCacheEvent, attributes)
}

type modelTrackingTracer struct{ trace.Tracer }

func (t modelTrackingTracer) Start(
	ctx context.Context,
	name string,
	opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	spanContext, span := t.Tracer.Start(ctx, name, opts...)
	run, ok := ctx.Value(agentRunContextKey{}).(*AgentRun)
	if ok && spanStartIsModel(opts) {
		run.trackModelSpan(span)
	}
	return spanContext, span
}

func spanStartIsModel(opts []trace.SpanStartOption) bool {
	config := trace.NewSpanStartConfig(opts...)
	for _, item := range config.Attributes() {
		if string(item.Key) == genAIOperationName && validModelOperation(item.Value.AsString()) {
			return true
		}
	}
	return false
}

func activeModelSpan(run *AgentRun, span trace.Span) error {
	if span == nil || !span.IsRecording() {
		return fmt.Errorf("no active model span")
	}
	spanContext := span.SpanContext()
	runContext := run.span.SpanContext()
	if span == run.span || (spanContext.IsValid() && runContext.IsValid() && spanContext.SpanID() == runContext.SpanID()) {
		return fmt.Errorf("active span is the agent run, not a model call")
	}
	if spanContext.IsValid() && runContext.IsValid() && spanContext.TraceID() != runContext.TraceID() {
		return fmt.Errorf("active model span does not belong to this agent run")
	}
	if !run.ownsModelSpanLocked(span) {
		return fmt.Errorf("active span is not an SDK-tracked model call")
	}
	return nil
}

func validModelOperation(operation string) bool {
	switch operation {
	case "chat", "text_completion", "generate_content", "embeddings", "fetch_response":
		return true
	default:
		return false
	}
}

func validContextIdentifier(value string, maxBytes int) bool {
	if value == "" || len(value) > maxBytes {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		switch {
		case character >= 'a' && character <= 'z':
		case character >= 'A' && character <= 'Z':
		case character >= '0' && character <= '9':
		case character == '.', character == '_', character == ':', character == '/', character == '-':
		default:
			return false
		}
	}
	return true
}

func validContextUint32(value int64) bool {
	return value >= 0 && value <= math.MaxUint32
}

func validLowerContextSHA256(value string) bool {
	if len(value) != contextSHA256Length {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func validContextSHA256(value string) bool {
	if len(value) != contextSHA256Length {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		if (character < '0' || character > '9') &&
			(character < 'a' || character > 'f') &&
			(character < 'A' || character > 'F') {
			return false
		}
	}
	return true
}

func validContextSourceKind(value string) bool {
	switch value {
	case "system", "developer", "user", "history", "retrieved", "memory",
		"tool_result", "file", "skill", "summary":
		return true
	default:
		return false
	}
}

func validContextSensitivity(value string) bool {
	switch value {
	case "public", "internal", "confidential", "restricted", "unspecified":
		return true
	default:
		return false
	}
}

func validContextVisibility(value string) bool {
	switch value {
	case "included", "excluded", "truncated":
		return true
	default:
		return false
	}
}

func validContextOverflow(value string) bool {
	switch value {
	case "none", "truncated", "dropped":
		return true
	default:
		return false
	}
}

func validContextCompactionTrigger(value string) bool {
	switch value {
	case "token_threshold", "turn_threshold", "manual", "cache_expiry":
		return true
	default:
		return false
	}
}

func validContextCompactionStrategy(value string) bool {
	switch value {
	case "summarize", "drop_oldest", "drop_tool_results", "dedup":
		return true
	default:
		return false
	}
}

func validContextCacheProvider(value string) bool {
	switch value {
	case "anthropic", "openai", "gemini", "adk", "custom":
		return true
	default:
		return false
	}
}

func validContextCacheOutcome(value string) bool {
	switch value {
	case "hit", "miss", "write", "refresh", "expire":
		return true
	default:
		return false
	}
}
