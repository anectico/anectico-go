package anectico

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	genAISystem                      = "gen_ai.system"
	genAIRequestModel                = "gen_ai.request.model"
	genAIResponseModel               = "gen_ai.response.model"
	genAIResponseID                  = "gen_ai.response.id"
	genAIOperationName               = "gen_ai.operation.name"
	genAIUsageInputTokens            = "gen_ai.usage.input_tokens"
	genAIUsageOutputTokens           = "gen_ai.usage.output_tokens"
	genAIUsageReasoningOutputTokens  = "gen_ai.usage.reasoning.output_tokens"
	genAIUsageCacheReadInputTokens   = "gen_ai.usage.cache_read.input_tokens"
	genAIUsageCacheCreateInputTokens = "gen_ai.usage.cache_creation.input_tokens"
	genAIResponseFinishReasons       = "gen_ai.response.finish_reasons"
	genAIToolName                    = "gen_ai.tool.name"
	genAIToolType                    = "gen_ai.tool.type"
	genAIToolCallID                  = "gen_ai.tool.call.id"
	genAIAgentName                   = "gen_ai.agent.name"
	genAIAgentID                     = "gen_ai.agent.id"

	genAIAgentVersion    = "gen_ai.agent.version"
	genAIConversationID  = "gen_ai.conversation.id"
	anecticoGenAICostUSD = "anectico.gen_ai.cost_usd"

	anecticoGenAIStreamAbandoned   = "anectico.gen_ai.stream.abandoned"
	anecticoAgentRunStatus         = "anectico.agent.run.status"
	anecticoAgentRunTerminalReason = "anectico.agent.run.terminal_reason"
	anecticoAgentHandoffTarget     = "anectico.agent.handoff.target"
	anecticoAgentHandoffReason     = "anectico.agent.handoff.reason"
	anecticoGuardrailName          = "anectico.guardrail.name"
	anecticoGuardrailResult        = "anectico.guardrail.result"
	anecticoGuardrailFindingClass  = "anectico.guardrail.finding_class"
	anecticoPolicyID               = "anectico.policy.id"
	anecticoPolicyVersion          = "anectico.policy.version"
	anecticoPolicyDecision         = "anectico.policy.decision"

	genAIContentPrompt     = "gen_ai.content.prompt"
	genAIContentCompletion = "gen_ai.content.completion"
	genAIPrompt            = "gen_ai.prompt"
	genAICompletion        = "gen_ai.completion"
	genAIToolCallArguments = "gen_ai.tool.call.arguments"
	genAIToolCallResult    = "gen_ai.tool.call.result"

	anecticoToolCallArgumentsBytes = "anectico.gen_ai.tool.call.arguments.byte_size"
	anecticoToolCallResultBytes    = "anectico.gen_ai.tool.call.result.byte_size"

	genAIOpExecuteTool = "execute_tool"
	genAIOpInvokeAgent = "invoke_agent"
)

const maxToolContentBytes = 32768

func boundToolContent(value string) (string, int64) {
	size := int64(len(value))
	if size <= maxToolContentBytes {
		return value, size
	}
	cut := maxToolContentBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut], size
}

type LLMMessage struct {
	Role    string
	Content string
}

type llmMessageWire struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func encodeLLMMessages(messages []LLMMessage) ([]byte, error) {
	wire := make([]llmMessageWire, len(messages))
	for i, message := range messages {
		wire[i] = llmMessageWire(message)
	}
	return json.Marshal(wire)
}

type LLMCall struct {
	Model            string
	ResponseModel    string
	ResponseID       string
	Provider         string
	Operation        string
	InputTokens      int64
	OutputTokens     int64
	ReasoningTokens  int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	CostUSD          *float64

	FinishReason string
	IsError      bool

	StreamAbandoned bool

	Messages []LLMMessage
	Output   string

	StartTime time.Time
	EndTime   time.Time

	ContextCache *ContextCache
}

func (c *Client) RecordLLMCall(ctx context.Context, opts LLMCall) error {
	if strings.TrimSpace(opts.Model) == "" {
		return fmt.Errorf("%w: an LLM call needs a Model", ErrInvalidArgument)
	}
	var cacheAttributes []attribute.KeyValue
	if opts.ContextCache != nil {
		attrs, err := contextCacheAttributes(*opts.ContextCache)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
		}
		cacheAttributes = attrs
	}
	if !c.telemetryRunning() {
		return nil
	}
	operation := opts.Operation
	if operation == "" {
		operation = "chat"
	}
	startOpts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String(genAIOperationName, operation)),
	}
	if !opts.StartTime.IsZero() {
		startOpts = append(startOpts, trace.WithTimestamp(opts.StartTime))
	}
	_, span := c.modelTracer().Start(ctx, fmt.Sprintf("%s %s", operation, opts.Model), startOpts...)

	var endOpts []trace.SpanEndOption
	if !opts.EndTime.IsZero() {
		endOpts = append(endOpts, trace.WithTimestamp(opts.EndTime))
	}
	defer func() { span.End(endOpts...) }()

	attrs := []attribute.KeyValue{
		attribute.String(genAIRequestModel, opts.Model),
	}
	attrs = append(attrs, agentIdentityAttributes(ctx, "")...)
	if distinctID := scopedDistinctID(ctx); distinctID != "" {
		attrs = append(attrs, attribute.String(baggageDistinctIDKey, distinctID))
	}
	if opts.ResponseModel != "" {
		attrs = append(attrs, attribute.String(genAIResponseModel, opts.ResponseModel))
	}
	if opts.ResponseID != "" {
		attrs = append(attrs, attribute.String(genAIResponseID, opts.ResponseID))
	}
	if opts.Provider != "" {
		attrs = append(attrs, attribute.String(genAISystem, opts.Provider))
	}
	if opts.InputTokens > 0 {
		attrs = append(attrs, attribute.Int64(genAIUsageInputTokens, opts.InputTokens))
	}
	if opts.OutputTokens > 0 {
		attrs = append(attrs, attribute.Int64(genAIUsageOutputTokens, opts.OutputTokens))
	}
	if opts.ReasoningTokens > 0 {
		attrs = append(attrs, attribute.Int64(genAIUsageReasoningOutputTokens, opts.ReasoningTokens))
	}
	if opts.CacheReadTokens > 0 {
		attrs = append(attrs, attribute.Int64(genAIUsageCacheReadInputTokens, opts.CacheReadTokens))
	}
	if opts.CacheWriteTokens > 0 {
		attrs = append(attrs, attribute.Int64(genAIUsageCacheCreateInputTokens, opts.CacheWriteTokens))
	}
	if opts.CostUSD != nil {
		attrs = append(attrs, attribute.Float64(anecticoGenAICostUSD, *opts.CostUSD))
	}
	if opts.FinishReason != "" {
		attrs = append(attrs, attribute.String(genAIResponseFinishReasons, opts.FinishReason))
	}

	if opts.StreamAbandoned {
		attrs = append(attrs, attribute.Bool(anecticoGenAIStreamAbandoned, true))
	}
	span.SetAttributes(attrs...)

	if len(opts.Messages) > 0 {
		if data, err := encodeLLMMessages(opts.Messages); err == nil {
			span.AddEvent(genAIContentPrompt, trace.WithAttributes(attribute.String(genAIPrompt, string(data))))
		}
	}
	if opts.Output != "" {
		completion := []LLMMessage{{Role: "assistant", Content: opts.Output}}
		if data, err := encodeLLMMessages(completion); err == nil {
			span.AddEvent(genAIContentCompletion, trace.WithAttributes(attribute.String(genAICompletion, string(data))))
		}
	}
	if cacheAttributes != nil {
		span.AddEvent(contextCacheEvent, trace.WithAttributes(cacheAttributes...))
	}

	if opts.IsError {
		span.SetStatus(codes.Error, "llm call error")
	} else {
		span.SetStatus(codes.Ok, "")
	}
	return nil
}

type ToolCall struct {
	Name           string
	Type           string
	CallID         string
	ConversationID string
	AgentName      string
	IsError        bool

	Arguments string
	Result    string
}

func (c *Client) RecordToolCall(ctx context.Context, opts ToolCall) error {
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		return fmt.Errorf("%w: a tool call needs a Name", ErrInvalidArgument)
	}
	if !c.telemetryRunning() {
		return nil
	}
	_, span := c.tracer.Start(ctx, fmt.Sprintf("%s %s", genAIOpExecuteTool, name), trace.WithSpanKind(trace.SpanKindInternal))
	defer span.End()

	attrs := []attribute.KeyValue{
		attribute.String(genAIOperationName, genAIOpExecuteTool),
		attribute.String(genAIToolName, name),
	}
	if opts.Type != "" {
		attrs = append(attrs, attribute.String(genAIToolType, opts.Type))
	}
	if opts.CallID != "" {
		attrs = append(attrs, attribute.String(genAIToolCallID, opts.CallID))
	}
	if opts.ConversationID != "" {
		attrs = append(attrs, attribute.String(genAIConversationID, opts.ConversationID))
	}
	attrs = append(attrs, agentIdentityAttributes(ctx, opts.AgentName)...)
	if opts.Arguments != "" {
		bounded, size := boundToolContent(opts.Arguments)
		attrs = append(attrs,
			attribute.String(genAIToolCallArguments, bounded),
			attribute.Int64(anecticoToolCallArgumentsBytes, size))
	}
	if opts.Result != "" {
		bounded, size := boundToolContent(opts.Result)
		attrs = append(attrs,
			attribute.String(genAIToolCallResult, bounded),
			attribute.Int64(anecticoToolCallResultBytes, size))
	}
	span.SetAttributes(attrs...)
	if opts.IsError {
		span.SetStatus(codes.Error, "tool call error")
	} else {
		span.SetStatus(codes.Ok, "")
	}
	return nil
}

type AgentRunOptions struct {
	AgentID        string
	AgentVersion   string
	ConversationID string
}

type AgentRunTerminalStatus string

const (
	AgentRunTerminalStatusCompleted AgentRunTerminalStatus = "completed"
	AgentRunTerminalStatusFailed    AgentRunTerminalStatus = "failed"
	AgentRunTerminalStatusTimedOut  AgentRunTerminalStatus = "timed_out"
	AgentRunTerminalStatusCancelled AgentRunTerminalStatus = "cancelled" //nolint:misspell // Canonical cross-SDK terminal status.
	AgentRunTerminalStatusMaxSteps  AgentRunTerminalStatus = "max_steps"
)

const maxAgentNameBytes = 128

var agentRunReasonPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

var agentHandoffTargetPattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,128}$`)

var (
	guardrailNamePattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,128}$`)
	guardrailCodePattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,64}$`)
)

type GuardrailDecision struct {
	Name string

	Result        string
	FindingClass  string
	PolicyID      string
	PolicyVersion string

	Decision PolicyDecision
}

type PolicyDecision string

const (
	PolicyDecisionAllow    PolicyDecision = "allow"
	PolicyDecisionDeny     PolicyDecision = "deny"
	PolicyDecisionModify   PolicyDecision = "modify"
	PolicyDecisionEscalate PolicyDecision = "escalate"
)

type AgentRun struct {
	span       trace.Span
	agentName  string
	agentID    string
	mu         sync.Mutex
	ended      bool
	modelSpans map[modelSpanIdentity]struct{}
}

type agentRunContextKey struct{}

func agentIdentityAttributes(ctx context.Context, name string) []attribute.KeyValue {
	run, ok := ctx.Value(agentRunContextKey{}).(*AgentRun)
	var id string
	if ok && (name == "" || name == run.agentName) {
		name, id = run.agentName, run.agentID
	}
	var attrs []attribute.KeyValue
	if name != "" {
		attrs = append(attrs, attribute.String(genAIAgentName, name))
	}
	if id != "" {
		attrs = append(attrs, attribute.String(genAIAgentID, id))
	}
	return attrs
}

type modelSpanIdentity struct {
	TraceID trace.TraceID
	SpanID  trace.SpanID
}

func spanIdentity(span trace.Span) (modelSpanIdentity, bool) {
	spanContext := span.SpanContext()
	if !spanContext.IsValid() {
		return modelSpanIdentity{}, false
	}
	return modelSpanIdentity{TraceID: spanContext.TraceID(), SpanID: spanContext.SpanID()}, true
}

func (r *AgentRun) trackModelSpan(span trace.Span) {
	identity, ok := spanIdentity(span)
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return
	}
	if r.modelSpans == nil {
		r.modelSpans = make(map[modelSpanIdentity]struct{})
	}
	r.modelSpans[identity] = struct{}{}
}

func (r *AgentRun) ownsModelSpanLocked(span trace.Span) bool {
	identity, ok := spanIdentity(span)
	if !ok {
		return false
	}
	_, tracked := r.modelSpans[identity]
	return tracked
}

func (r *AgentRun) End(_ context.Context, status AgentRunTerminalStatus, terminalReason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return nil
	}
	normalizedStatus := AgentRunTerminalStatus(strings.ToLower(strings.TrimSpace(string(status))))
	if normalizedStatus == "" {
		normalizedStatus = AgentRunTerminalStatusCompleted
	}
	if !validAgentRunTerminalStatus(normalizedStatus) {
		return fmt.Errorf("%w: invalid agent-run terminal status %q", ErrInvalidArgument, status)
	}
	reason := strings.ToLower(strings.TrimSpace(terminalReason))
	if reason == "" {
		reason = defaultAgentRunReason(normalizedStatus)
	}
	if !agentRunReasonPattern.MatchString(reason) {
		return fmt.Errorf("%w: invalid agent-run terminal reason code", ErrInvalidArgument)
	}
	r.ended = true
	r.span.SetAttributes(
		attribute.String(anecticoAgentRunStatus, string(normalizedStatus)),
		attribute.String(anecticoAgentRunTerminalReason, reason),
	)
	switch normalizedStatus {
	case AgentRunTerminalStatusCompleted:
		r.span.SetStatus(codes.Ok, "")
	case AgentRunTerminalStatusFailed, AgentRunTerminalStatusTimedOut:
		r.span.SetStatus(codes.Error, string(normalizedStatus))
	case AgentRunTerminalStatusCancelled, AgentRunTerminalStatusMaxSteps:
		r.span.SetStatus(codes.Unset, "")
	}
	r.span.End()
	return nil
}

func (r *AgentRun) RecordHandoff(ctx context.Context, target, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return fmt.Errorf("agent run already ended")
	}
	trimmedTarget := strings.TrimSpace(target)
	if !agentHandoffTargetPattern.MatchString(trimmedTarget) {
		return fmt.Errorf("%w: invalid agent handoff target %q", ErrInvalidArgument, target)
	}
	attrs := []attribute.KeyValue{attribute.String(anecticoAgentHandoffTarget, trimmedTarget)}
	if trimmedReason := strings.ToLower(strings.TrimSpace(reason)); trimmedReason != "" {
		if !agentRunReasonPattern.MatchString(trimmedReason) {
			return fmt.Errorf("%w: invalid agent handoff reason code", ErrInvalidArgument)
		}
		attrs = append(attrs, attribute.String(anecticoAgentHandoffReason, trimmedReason))
	}
	r.span.SetAttributes(attrs...)
	return nil
}

func (r *AgentRun) RecordGuardrail(ctx context.Context, decision GuardrailDecision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	attrs, err := guardrailAttributes(decision)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return fmt.Errorf("agent run already ended")
	}
	r.span.SetAttributes(attrs...)
	return nil
}

func guardrailAttributes(decision GuardrailDecision) ([]attribute.KeyValue, error) {
	name := strings.TrimSpace(decision.Name)
	if !guardrailNamePattern.MatchString(name) {
		return nil, fmt.Errorf("%w: invalid guardrail name %q", ErrInvalidArgument, decision.Name)
	}
	attrs := []attribute.KeyValue{attribute.String(anecticoGuardrailName, name)}

	optional := []struct {
		key     string
		value   string
		pattern *regexp.Regexp
		label   string
	}{
		{anecticoGuardrailResult, strings.TrimSpace(decision.Result), guardrailCodePattern, "result"},
		{
			anecticoGuardrailFindingClass, strings.TrimSpace(decision.FindingClass),
			guardrailCodePattern, "finding class",
		},
		{anecticoPolicyID, strings.TrimSpace(decision.PolicyID), guardrailNamePattern, "policy id"},
		{
			anecticoPolicyVersion, strings.TrimSpace(decision.PolicyVersion),
			guardrailCodePattern, "policy version",
		},
	}
	for i := range optional {
		field := optional[i]
		if field.value == "" {
			continue
		}
		if !field.pattern.MatchString(field.value) {
			return nil, fmt.Errorf("%w: invalid guardrail %s", ErrInvalidArgument, field.label)
		}
		attrs = append(attrs, attribute.String(field.key, field.value))
	}

	if verdict := strings.ToLower(strings.TrimSpace(string(decision.Decision))); verdict != "" {
		if !validPolicyDecision(verdict) {
			return nil, fmt.Errorf("%w: invalid policy decision %q", ErrInvalidArgument, decision.Decision)
		}
		attrs = append(attrs, attribute.String(anecticoPolicyDecision, verdict))
	}
	return attrs, nil
}

func validPolicyDecision(decision string) bool {
	switch decision {
	case "allow", "deny", "modify", "escalate":
		return true
	default:
		return false
	}
}

func validAgentRunTerminalStatus(status AgentRunTerminalStatus) bool {
	switch status {
	case AgentRunTerminalStatusCompleted, AgentRunTerminalStatusFailed, AgentRunTerminalStatusTimedOut,
		AgentRunTerminalStatusCancelled, AgentRunTerminalStatusMaxSteps:
		return true
	default:
		return false
	}
}

func defaultAgentRunReason(status AgentRunTerminalStatus) string {
	switch status {
	case AgentRunTerminalStatusTimedOut:
		return "timeout"
	case AgentRunTerminalStatusCancelled:
		return "user_cancelled" //nolint:misspell // Canonical safe reason code.
	default:
		return string(status)
	}
}

func validAgentName(agent string) bool {
	trimmed := strings.TrimSpace(agent)
	return trimmed != "" && trimmed == agent && len(agent) <= maxAgentNameBytes &&
		utf8.ValidString(agent) && !strings.ContainsFunc(agent, unicode.IsControl)
}

func (c *Client) StartAgentRun(ctx context.Context, agent string, opts AgentRunOptions) (context.Context, *AgentRun, error) {
	if !validAgentName(agent) {
		noop := &AgentRun{span: trace.SpanFromContext(context.Background())}
		return ctx, noop, fmt.Errorf("%w: an agent name must be 1 to %d bytes of UTF-8 without control characters or surrounding whitespace", ErrInvalidArgument, maxAgentNameBytes)
	}
	if !c.telemetryRunning() {
		return ctx, &AgentRun{span: trace.SpanFromContext(context.Background())}, nil
	}
	ctx, span := c.tracer.Start(ctx, fmt.Sprintf("%s %s", genAIOpInvokeAgent, agent), trace.WithSpanKind(trace.SpanKindInternal))
	attrs := []attribute.KeyValue{
		attribute.String(genAIOperationName, genAIOpInvokeAgent),
		attribute.String(genAIAgentName, agent),
	}
	if opts.AgentID != "" {
		attrs = append(attrs, attribute.String(genAIAgentID, opts.AgentID))
	}
	if opts.AgentVersion != "" {
		attrs = append(attrs, attribute.String(genAIAgentVersion, opts.AgentVersion))
	}
	if opts.ConversationID != "" {
		attrs = append(attrs, attribute.String(genAIConversationID, opts.ConversationID))
	}
	span.SetAttributes(attrs...)
	run := &AgentRun{
		span: span, agentName: agent, agentID: opts.AgentID,
		modelSpans: make(map[modelSpanIdentity]struct{}),
	}
	return context.WithValue(ctx, agentRunContextKey{}, run), run, nil
}

func (c *Client) modelTracer() trace.Tracer {
	return modelTrackingTracer{Tracer: c.tracer}
}
