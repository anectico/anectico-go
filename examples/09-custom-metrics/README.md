# Example 09: Custom Metrics

Learn how to record and track custom business and technical metrics.

## What You'll Learn

- Record counter metrics (events, requests)
- Use gauge metrics (current values)
- Create histogram metrics (distributions)
- Track business metrics (revenue)
- Get an OpenTelemetry meter with `anecticootel.Meter(client)`
- Find the metrics through your agent

## Prerequisites

- Access to a provisioned Anectico organization
- Project-bound native ingestion key from the console’s **Agents and keys** (`/agents`)
- Go 1.26+ (the SDK module pins its toolchain patch release)

## Run

```bash
export ANECTICO_INGEST_KEY="an_us_<your-capture-key>"
cd examples/09-custom-metrics
go mod tidy
go run main.go
```

## The Meter

```go
meter := anecticootel.Meter(client)
counter, err := meter.Int64Counter("http.requests", metric.WithUnit("{request}"))
counter.Add(ctx, 1, metric.WithAttributes(attribute.String("method", "GET")))
```

`anecticootel` is `go.anectico.com/sdk/otel`. The meter is a standard OpenTelemetry
`metric.Meter`; the client exports what it records over OTLP. `client.Flush` sends the pending
points and `client.Shutdown` sends the rest.

## Metric Types

### Counter
Monotonically increasing values:
- HTTP requests
- Error count
- User signups
- Revenue

### Gauge
Current snapshot values:
- CPU usage
- Memory consumption
- Active connections
- Queue depth

### Histogram
Value distributions:
- Request latency
- Response size
- Processing time
- Query duration

## Next Steps

- Ask your agent for the metrics, or run `anectico metrics list`
- **Example 01**: Trace the operations behind the metrics

## Learn More

- [OpenTelemetry Metrics](https://opentelemetry.io/docs/concepts/signals/metrics/)
- [Metrics and logs](../../README.md#start-one-client)
