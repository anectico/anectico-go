# Example 03: Gin Framework Integration

Learn how to add tracing and error capture to Gin web applications.

## What You'll Learn

- Instrument Gin with `anecticogin.Middleware`
- Get one server span per request, and Issues for handler failures
- Attribute a request to the customer with `anectico.ContextWithDistinctID`
- Trace operations within handlers with `anecticootel.Tracer(client)`
- Find request traces through your agent

## Prerequisites

- Access to a provisioned Anectico organization
- Project-bound native ingestion key from the console’s **Agents and keys** (`/agents`)
- Go 1.26+ (the SDK module pins its toolchain patch release)

## Run

```bash
export ANECTICO_INGEST_KEY="an_us_<your-capture-key>"
cd examples/03-gin-integration
go mod tidy
go run main.go
```

The server will start on http://localhost:8081

## Test Endpoints

In a separate terminal, test the API:

```bash
curl http://localhost:8081/users/123

curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user_123" \
  -d '{"item":"book","quantity":2}'

curl -X POST http://localhost:8081/orders \
  -H "X-User-ID: user_123" \
  -d '{"item":"out-of-stock"}'

curl http://localhost:8081/health
```

## Expected Output

Server output:
```
🌐 Anectico Gin Integration Example
===================================
✅ Anectico client initialized

🚀 Starting Gin server on :8081

Try these commands:
  curl http://localhost:8081/users/123
  curl http://localhost:8081/health
  curl -X POST http://localhost:8081/orders -H 'X-User-ID: user_123' -d '{"item":"book","quantity":2}'

Press Ctrl+C to stop
```

## Key Concepts

### The Middleware
```go
router := gin.New()
router.Use(gin.Recovery())
router.Use(anecticogin.Middleware(client, anecticogin.WithSkip(func(c *gin.Context) bool { return c.Request.URL.Path == "/health" })))
```

`anecticogin.Middleware` records one server span per request with the current HTTP semantic
conventions. Register it after Gin's recovery middleware: a recovered panic and the errors a handler
adds with `c.Error` become one Issue occurrence, while Gin keeps control of the response. Final 4xx
responses do not create Issues.

Other options: `WithTrustIncomingIdentity()` (adopt identity baggage only behind a trusted
gateway), `WithSkip(func)`, `WithSpanNameFormatter(func)`, `WithCustomAttributes(func)`,
`WithCaptureHeaders(names...)`, `WithSensitiveHeaders(names...)` and `WithCaptureClientIP()`.

### The Customer
The example's `identifyCustomer` middleware reads the authenticated user (here, the `X-User-ID`
header) and puts it on the request context with `anectico.ContextWithDistinctID`. Errors captured
with that context are attributed to the person.

### Nested Spans in Handlers
Handlers create child spans from the request context:
```
POST /orders
├─ inventory.validate (30ms)
└─ payment.charge (50ms)
```

## Viewing Traces

1. Make a few requests to the API
2. Ask your connected agent to search traces for service `gin-api` in the example’s project, or run
   `anectico traces search --service gin-api`
3. Open the trace proof link returned through MCP
4. Check the read-only evidence:
   - Request timeline
   - HTTP attributes (method, route, status)
   - Nested operations (inventory, payment)

## Best Practices

### ✅ Do This

```go
ctx, span := tracer.Start(c.Request.Context(), "operation")
defer span.End()

span.SetAttributes(
    attribute.String("order_id", orderID),
)

client.CaptureError(ctx, err, anectico.WithErrorLevel(anectico.ErrorLevelWarning))
```

### ❌ Don't Do This

```go
ctx, span := tracer.Start(context.Background(), "operation")
```

A background context loses the request's trace and customer. Always end the spans you start, and
do not capture an error per item in a loop.

## Experiment

1. **Add more routes**: Create additional handlers with different operations
2. **Simulate slow requests**: Add longer sleep times and look at the trace
3. **Test error scenarios**: Call `c.Error(err)` or panic in a handler and see the Issue

## Next Steps

- **Example 02**: Capture errors with tags, extra data and levels
- **Example 09**: Record custom metrics

## Troubleshooting

**Problem**: Server starts but no traces appear
**Solution**:
- Make actual HTTP requests (traces are only created when handling requests)
- Verify the API key is set: `test -n "$ANECTICO_INGEST_KEY"`
- Call `/health`: `export_failures` and `last_export_error` name a refused key or an unreachable host

**Problem**: Nested spans not showing hierarchy
**Solution**:
- Start child spans from `c.Request.Context()`

## Learn More

- [Gin middleware](../../instrumentation/gin/README.md)
- [Gin Framework Documentation](https://gin-gonic.com/docs/)
- [OpenTelemetry HTTP Conventions](https://opentelemetry.io/docs/specs/semconv/http/)
- [Framework and provider integrations](../../README.md#integrations)
