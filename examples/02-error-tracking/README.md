# Example 02: Error Tracking

Learn how to capture, track, and debug errors with rich context.

## What You'll Learn

- Capture errors with automatic stack traces
- Add tags and extra data for debugging
- Attach the customer's distinct ID to errors
- Use different error severity levels
- Capture informational messages
- Triage issues through your agent and open a read-only issue proof page

## Prerequisites

- Access to a provisioned Anectico organization
- Project-bound native ingestion key from the console’s **Agents and keys** (`/agents`)
- Go 1.26+ (the SDK module pins its toolchain patch release)

## Setup

1. Set your API key:
   ```bash
   export ANECTICO_INGEST_KEY="an_us_<your-capture-key>"
   ```

2. Run the example:
   ```bash
   cd examples/02-error-tracking
   go mod tidy
   go run main.go
   ```

3. Ask your connected agent to find the example’s trace or issue in the same project. Open the
   MCP result’s read-only proof link.

## Expected Output

```
🐛 Anectico Error Tracking Example
==================================
✅ Anectico client initialized with error tracking

Example 1: Capturing a basic error
   ✓ Error captured with ID: 3f0c9a1e5b7d4c2a8e6f1b3d5a7c9e0f
   Error: insufficient funds

Example 2: Error with tags and extra data
   ✓ Error captured with ID: 9b2d4f6a8c0e1b3d5f7a9c1e3b5d7f9a
   Tags: payment_method=credit_card, currency=USD, gateway=stripe
   Extra: amount=99.99, card_id=card_123, attempt=1

Example 3: Error with user context
   ✓ Error captured with ID: 1a3c5e7b9d0f2a4c6e8b0d2f4a6c8e0b
   User: user_12345
   Segment: premium

Example 4: Different error severity levels
   ✓ Debug error: ...
   ✓ Warning error: ...
   ✓ Error level: ...
   ✓ Fatal error: ...

Example 5: Capturing informational messages
   ✓ Info message: ...
   ✓ Warning message: ...

⏳ Flushing errors...

📊 Stats:
   Errors captured: 9
   Export failures: 0

✅ Errors sent to Anectico!
🔍 Ask your agent for them ("what errors came in during the last hour?"), or run:
   anectico issues list
```

## Key Concepts

### Automatic Stack Traces
Every error captured includes a stack trace showing:
- Function names
- File paths
- Line numbers
- Call hierarchy

This helps you quickly locate where errors originate.

### Error Levels
Choose the appropriate severity with `anectico.WithErrorLevel`:
- **Debug**: Detailed troubleshooting (cache misses, verbose logs)
- **Info**: Normal operations (user actions, system events)
- **Warning**: Unusual but not critical (slow queries, rate limits)
- **Error**: Something went wrong (payment failures, validation errors)
- **Fatal**: Critical failures (database down, out of memory)

`CaptureError` defaults to `error`; `CaptureMessage` takes its level the same way.

### Tags vs Extra Data
- **Tags**: Strings for filtering (endpoint, method, gateway)
- **Extra**: Any data type for detailed context (request bodies, configurations)

### The Customer
Put the customer's distinct ID on the request context with
`anectico.ContextWithDistinctID(ctx, id)`. Every error captured with that context is attributed to
the person, so you can see which customers are affected.

## Viewing Errors

Anectico has no error list to browse. Your AI agent reads the issues, and hands
you a link when there is one issue worth opening.

1. Ask your agent, connected to Anectico over MCP: "what errors came in during
   the last hour?" Or run `anectico issues list`.
2. Errors are grouped into issues by message.
3. Open one issue (the link your agent gives you, or `anectico issues view <issue-id>`) to see:
   - Full stack trace
   - The affected people
   - Custom tags and extra data
   - Related traces
   - Occurrence timeline

## Best Practices

### ✅ Do This

```go
ctx = anectico.ContextWithDistinctID(ctx, userID)

client.CaptureError(ctx, err,
    anectico.WithTags(map[string]string{
        "endpoint": "/api/checkout",
        "method":   "POST",
    }),
    anectico.WithExtras(map[string]any{"request_id": reqID}),
)
```

### ❌ Don't Do This

```go
client.CaptureError(ctx, err,
    anectico.WithTags(map[string]string{
        "password":    userPassword,
        "credit_card": cardNumber,
    }),
)
```

Errors without context are hard to debug, and tags must never carry secrets or card data.

## Experiment

Try modifying the example:

1. **Add custom error types**: Create your own error types with additional fields
2. **Test sampling**: Set `anectico.WithErrorsSampleRate(0.5)` to capture only 50% of errors
3. **Group differently**: Pass `anectico.WithFingerprint("checkout", "card-declined")` to choose the issue

## Production Configuration

For production environments:

```go
client, _ := anectico.New(
    anectico.WithServiceName("payment-service"),
    anectico.WithEnvironment("production"),
    anectico.WithErrorsSampleRate(0.25),
    anectico.WithRelease("v1.2.3"),
)
```

## Next Steps

- **Example 03**: See automatic error capture with the Gin framework
- **Example 09**: Record custom metrics

## Troubleshooting

**Problem**: Errors do not reach your agent
**Solution**:
- Verify API key is set: `test -n "$ANECTICO_INGEST_KEY"`
- Check the errors sample rate is above 0
- Read `client.Stats()`: `ExportFailures` and `LastExportError` name a refused key or an unreachable host
- Wait 5-10 seconds for processing

**Problem**: Too many errors in production
**Solution**:
- Use `anectico.WithErrorsSampleRate(0.1)` for 10% sampling
- Use error levels appropriately

## Learn More

- [Recording errors and customer context](../../README.md#start-one-client)
- [OpenTelemetry Exception Spec](https://opentelemetry.io/docs/specs/otel/trace/semantic_conventions/exceptions/)
