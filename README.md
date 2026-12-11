# Anectico Go SDK

Traces, metrics, logs, errors, product events, feature flags and AI-call telemetry for Go services,
all attributed to the customer of each request.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk)
and the guide is [anectico.com/docs/instrument/go](https://anectico.com/docs/instrument/go).

## Install

```bash
go get go.anectico.com/sdk@v1
```

Go 1.26 or later. The package name is `anectico`.

## Start one client

```go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	anectico "go.anectico.com/sdk"
)

func main() {
	client, err := anectico.New(
		anectico.WithAPIKey(os.Getenv("ANECTICO_INGEST_KEY")),
		anectico.WithCaptureAPIKey(os.Getenv("ANECTICO_CAPTURE_API_KEY")),
		anectico.WithServiceName("orders-api"),
		anectico.WithEnvironment("production"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Shutdown(ctx); err != nil {
			log.Print(err)
		}
	}()

	http.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
		ctx := anectico.ContextWithDistinctID(r.Context(), r.Header.Get("X-User-ID"))
		if _, err := client.Capture(ctx, "order_viewed", nil); err != nil {
			client.CaptureError(ctx, err)
		}
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
```

`New` does no network I/O and returns a ready client. Keep one per process and call `Shutdown`
before exit. The first `Shutdown` call performs cleanup using its context. Concurrent calls wait
for that result within their own contexts; canceling a waiting call leaves cleanup running.
After cleanup completes, every call returns the stored result, even with a canceled context.
A client needs at least one key:

| Key | Option | Environment variable | Enables |
| --- | --- | --- | --- |
| `native_ingest` (`ingest:write`) | `WithAPIKey` | `ANECTICO_INGEST_KEY` | traces, metrics, logs, errors, AI calls |
| `server_capture` (`analytics:write`) | `WithCaptureAPIKey` | `ANECTICO_CAPTURE_API_KEY` | product events, identity, groups, flag exposures, crawler requests |
| management key with `flags:read` | `WithFlagsAPIKey` | `ANECTICO_FLAGS_API_KEY` | `Flags().Decide`, local evaluation |

The ingest host comes from the region in the keys; `WithEndpoint` or `ANECTICO_INGEST_URL` replaces it
for every request. The SDK sets no OpenTelemetry globals (use `anecticootel.SetGlobal` from
`go.anectico.com/sdk/otel` if you want them), writes nothing to standard output, and keeps no
customer identity of its own: name the customer with `anectico.ContextWithDistinctID`.

## End-user feedback on an AI answer

Send a person's thumbs-up or thumbs-down on a model answer as one product event (it needs
`WithCaptureAPIKey`), linked to the answer by the provider's response ID or the run's trace ID:

```go
messageID, err := client.AIFeedback(ctx, anectico.AIFeedback{ResponseID: completion.ID, Score: -1, Comment: "Wrong refund amount"})
```

`Score` is `-1`, `0` or `1`; invalid input returns an error matching `anectico.ErrInvalidArgument`.
The returned message id is the one the event's delivery outcome carries. The event is `$ai_feedback` with the OpenTelemetry GenAI evaluation
attributes; your agent finds the disliked runs with `anectico agent-runs list --feedback negative`.
See [Record LLM calls](https://anectico.com/docs/instrument/llm-calls#record-what-your-users-thought-of-an-answer).

## Capture only: `go.anectico.com/sdk/capture`

`go.anectico.com/sdk/capture` is a separate module versioned 0.x, outside the 1.0 compatibility
promise (`go get go.anectico.com/sdk/capture`). For a command-line tool, a short job or anything that must not link OpenTelemetry, gRPC or
protobuf, the `capture` package sends product events and nothing else. It imports only the Go
standard library, keeps no package-level state and reads no environment variables: everything
comes from its `Config`.

```go
client, err := capture.New(capture.Config{
	Endpoint:   "https://ingest.anectico.com",
	APIKey:     captureKey,
	HTTPClient: &http.Client{Timeout: 3 * time.Second},
	Release:    version,
})
if err != nil {
	return err
}
result, err := client.Send(ctx, capture.Event{
	Event:      "report exported",
	DistinctID: userID,
	Properties: map[string]any{"format": "csv"},
})
```

`Send` posts one request of up to 100 events (and 1 MiB) and returns when the server has answered or
`ctx` ends; it never queues, batches in the background or retries. It fills an empty `MessageID`
and a zero `Timestamp`, adds `$release` and `$environment` when configured, refuses redirects and
reads at most 64 KiB of the reply. The `Result` holds the HTTP status, the request ID and one
`Item` per event with its `MessageID` and delivery: queued, rejected (with a reason such as
`invalid_event` or `unauthenticated`) or unknown (send it again later with the same `MessageID`). The error
is `nil` only when every event was queued; otherwise match it with `errors.Is` against
`capture.ErrNotAccepted`, `capture.ErrUnexpectedResponse` (a redirect or a reply that is not a
capture acknowledgement), `capture.ErrInvalidEvent` or the context's error. `capture.Encode` returns
the exact request body without sending it, for a dry run or a log. Without `HTTPClient` the client
uses a 10 s timeout.

## Integrations

Each integration is a separate module, so the core SDK adds no framework or gRPC to your build:

```text
go.anectico.com/sdk/otel                       OpenTelemetry access (core module)
go.anectico.com/sdk/instrumentation/grpc       anecticogrpc
go.anectico.com/sdk/instrumentation/gin        anecticogin
go.anectico.com/sdk/instrumentation/echo       anecticoecho (Echo v5)
go.anectico.com/sdk/instrumentation/fiber      anecticofiber (Fiber v3)
go.anectico.com/sdk/instrumentation/openai     anecticoopenai (provider middleware)
go.anectico.com/sdk/instrumentation/anthropic  anecticoanthropic (provider middleware)
```

Each framework adapter follows one framework major version. A new framework major gets a new module
path (for example `go.anectico.com/sdk/instrumentation/echo/v6`), so upgrading never breaks an
existing import.

## Production checklist

- Set a stable service name, environment and release.
- Name the customer on every request context; never share one across requests.
- Propagate identity only to trusted services (`WithTrustIncomingIdentity` only behind a gateway).
- Keep prompt and completion capture and high-cardinality metric attributes off unless reviewed.
- Watch `client.Stats()`: `ExportFailures` counts failed exports and `LastExportError` holds the
  last one, such as a refused key or an unreachable host.
- Write struct literals with field names; result structs may gain fields and returned value sets
  (`EventOutcomeKind`, `DeliveryErrorReason`, `EvaluationReason`) may gain values.

## License

MIT. See [LICENSE](./LICENSE). Security reports: [SECURITY.md](./SECURITY.md).
