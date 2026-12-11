# Changelog

All notable changes to `go.anectico.com/sdk` and its instrumentation modules are recorded here.
The modules follow semantic versioning.

## 1.0.0

First public release. Requires Go 1.26 or later.

### Modules

- Core module `go.anectico.com/sdk` (package `anectico`) with the OpenTelemetry integration package
  `go.anectico.com/sdk/otel`.
- Separate modules, each at 1.0.0: `go.anectico.com/sdk/instrumentation/grpc`,
  `.../gin`, `.../echo` (Echo v5), `.../fiber` (Fiber v3), `.../openai` and `.../anthropic`. gRPC is
  its own module, so the core SDK adds no gRPC dependency to an application that does not use it.
  Each instrumentation module depends only on the core module's public API.
- `go.anectico.com/sdk/capture`, a standard-library-only client that sends product events and
  nothing else, is a separate module versioned 0.x. It is not covered by the 1.0 compatibility
  promise.
- Framework majors: each framework module follows one framework major version. A new framework
  major gets a new module path (for example `go.anectico.com/sdk/instrumentation/echo/v6`), never a
  breaking change to the existing module.

### Client

- `New(opts...) (*Client, error)` returns a ready client without network I/O. One client carries
  telemetry (`WithAPIKey`), product events (`WithCaptureAPIKey`) and flags (`WithFlagsAPIKey`).
  Traces, metrics and logs are sent over OTLP/HTTP to the host derived from the key region, which
  `WithEndpoint` or `ANECTICO_INGEST_URL` replaces.
- `Flush(ctx) (FlushResult, error)` and `Shutdown(ctx) error`. `Shutdown` fits
  `func(context.Context) error` hooks; a failed final export is its error (`ErrDropped`,
  `ErrRetryPending`).
- `Stats()` reports counters including `EventsPending` and `LastExportError` (an `error`).
- `WithDiagnosticLogger` and `WithLogLevel` control the SDK's own diagnostics; `Logger()` ships
  application logs. The SDK installs no OpenTelemetry globals (`anecticootel.SetGlobal` does on
  request) and writes nothing to standard output.
- Errors: `ErrInvalidConfig` comes only from `New`; `ErrInvalidArgument` marks every invalid call
  argument; `ErrNotConfigured`, `ErrDistinctIDRequired`, `ErrShutdown`, `ErrRetryPending` and
  `ErrDropped` report state and delivery.

### Product events

- `Capture`, `CaptureRevenue`, `CaptureVerification`, `Identify`, `Group` and `AIFeedback` return
  `(messageID string, err error)` and take `...CaptureOption` (`WithDistinctID`, `WithGroups`,
  `WithSessionID`, `WithMessageID`, `WithTimestamp`). While opted out they return `("", nil)`.
  `Group` takes the customer from `WithDistinctID` or the request context.
- `CaptureRevenue` rounds the amount to four decimal places.
- `WithEventOutcomeHandler` delivers one `EventOutcome` per recorded event, with an
  `EventOutcomeKind` and an open `DeliveryErrorReason`; for an `invalid_event` rejection `Field` and
  `Rule` name the refused input and the broken rule. `WithDeliveryErrorHandler` delivers
  `DeliveryError`; `DeliveryErrorReasonUnreachable` is a signal, not a drop: the events stay queued.
- Capture requests are bounded at 100 events and 1 MiB, retry with exponential backoff and jitter,
  honour `429` and `Retry-After`, and never follow redirects.
- `CrawlerMiddleware` reports AI and search crawler requests; `WithCrawlerDetector` takes a
  `func(CrawlerRequest) bool`.

### Errors, flags and AI

- `CaptureError` and `CaptureMessage` return the occurrence id, or `""` when sampled out or when
  telemetry is off. Error options: `WithErrorLevel`, `WithTags`, `WithExtras`, `WithFingerprint`,
  `WithStackTrace`, `WithErrorTimestamp`.
- Feature flags through `Flags().Decide`; local evaluation through
  `NewLocalFlags(projectID, opts...)` and `Evaluate(ctx, key, distinctID, DecideOptions)`, whose
  `LocalEvaluation` has a `json.RawMessage` payload and an `Err` matching the flag sentinels
  (`ErrFlagSnapshotUnavailable`, `ErrFlagSnapshotStale`, `ErrFlagInvalidVariant`,
  `ErrFlagUnsupportedCondition`, `ErrDistinctIDRequired`). Exposures are deduplicated on person,
  flag, value, definition version and evaluation mode.
- `RecordLLMCall(ctx, LLMCall) error` and `RecordToolCall(ctx, ToolCall) error` refuse a call
  without a model or a tool name. `LLMCall.ContextCache` carries a prompt-cache result
  (`ContextCache` with `ContextCacheProvider`, `ContextCacheOutcome`, `TTL`, `LatencySaved` and
  `CostSavedUSD`).
- `StartAgentRun(ctx, agent, AgentRunOptions) (context.Context, *AgentRun, error)`;
  `AgentRun.End(ctx, status, reason)`, `RecordHandoff` and `RecordGuardrail`, with
  `AgentRunTerminalStatus*` and `PolicyDecision*` constants.
- `AIFeedback` records an end user's verdict on an AI answer, linked by `ResponseID` or `TraceID`.
- Recording context assembly, context compaction and a run-level cache result is not part of 1.0;
  it will be added in a later minor release.
- OpenAI and Anthropic provider middleware records every endpoint, streamed or not, including the
  provider's response id, and returns the provider's own types.
- gRPC, Gin, Echo and Fiber instrumentation records current HTTP and RPC semantic conventions; the
  client address is recorded only with `WithCaptureClientIP()`. gRPC client interceptors and
  `DialOptions` take `...ClientOption`, a type separate from the server `Option`.

### Known constraint

The core module depends on the pre-1.0 OpenTelemetry OTLP log exporter
(`go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp`). No public type exposes it, but an
application that upgrades it independently can break the SDK's build through minimal version
selection.
