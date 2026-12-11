# Example 01: Basic Tracing

Learn the fundamentals of distributed tracing with Anectico.

## What You'll Learn

- Initialize the Anectico client
- Get an OpenTelemetry tracer with `anecticootel.Tracer(client)`
- Create and end spans
- Build parent-child span relationships
- Add custom attributes for rich context
- Find traces through your agent and open a read-only trace proof page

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
   cd examples/01-basic-tracing
   go mod tidy
   go run main.go
   ```

3. Ask your connected agent to find the example’s trace or issue in the same project. Open the
   MCP result’s read-only proof link.

## Expected Output

```
🚀 Anectico Basic Tracing Example
=================================
✅ Anectico client initialized

Example 1: Creating a simple trace
   Processing data...
   ✓ Span created: 'process_data'

Example 2: Creating nested spans
   Started parent span: 'parent_operation'
   ├─ Started child span: 'child_operation_1'
   └─ Started child span: 'child_operation_2'
   ✓ Created hierarchical trace with 3 spans

Example 3: Adding custom attributes
   Added 8 custom attributes:
   - user_id: user_123
   - user_email: john@example.com
   - order_id: 42
   - order_total: 199.99
   - payment_method: credit_card
   - region: us-west-2
   - is_premium: true
   - items_count: 3
   ✓ Span with rich attributes created

⏳ Flushing data...

📊 Stats:
   Export failures: 0
   Spans dropped: 0

✅ Trace sent to Anectico!
🔍 Ask your agent for it ("show the latest traces of basic-example"), or run:
   anectico traces search --service basic-example
```

## Viewing Your Traces

Anectico has no trace list to browse. Your AI agent reads the data, and hands
you a link when there is one trace worth opening.

1. Ask your agent, connected to Anectico over MCP: "show the latest traces of
   `basic-example`". It answers with the traces and, for each one, a link to
   that trace's page.
2. Or use the CLI: `anectico traces search --service basic-example`, then
   `anectico traces get <trace-id>` for the span hierarchy and the custom
   attributes.

## Key Concepts

### Spans
A span represents a single operation in your distributed system. It records:
- **Name**: What operation is being performed
- **Start time**: When the operation began
- **Duration**: How long it took
- **Status**: Success, error, or other states
- **Attributes**: Custom metadata

### Parent-Child Relationships
When you pass a context from one span to another, they form a hierarchy:
```
parent_operation (200ms)
├─ child_operation_1 (50ms)
└─ child_operation_2 (50ms)
```

This helps visualize the flow of requests through your system.

### Attributes
Attributes are key-value pairs that provide context:
- **High cardinality** (user IDs, order IDs): Helps find specific requests
- **Low cardinality** (region, payment method): Helps group and filter
- **Types**: Strings, integers, floats, booleans

## Experiment

Try modifying the example:

1. **Add more spans**: Create additional child spans to see deeper hierarchies
2. **Add errors**: Import `go.opentelemetry.io/otel/codes` and call `span.SetStatus(codes.Error, "Something went wrong")`
3. **Change attributes**: Add your own custom attributes
4. **Adjust timing**: Change `time.Sleep()` durations to see how it affects traces

## Next Steps

- **Example 02**: Learn how to capture and track errors
- **Example 03**: See automatic tracing with the Gin web framework
- **Example 09**: Record custom metrics

## Troubleshooting

**Problem**: Your agent cannot find the example’s traces
**Solution**:
- Verify API key is set: `test -n "$ANECTICO_INGEST_KEY"`
- Check for authentication errors in output
- Ensure API key is valid (Console → Agents and keys)
- Allow upload and processing to finish, then query the correct project and time window; see
  [Verify setup](https://anectico.com/docs/start/verify-setup/) to distinguish lag from missing capture

**Problem**: Build errors
**Solution**:
- Run `go mod tidy` to download dependencies
- Ensure Go 1.26+ (the SDK module pins its toolchain patch release) is installed
- Check that you're in the correct directory

## Learn More

- [OpenTelemetry Tracing Spec](https://opentelemetry.io/docs/concepts/signals/traces/)
- [Anectico SDK Documentation](../../README.md)
- [Connecting telemetry to a customer](../../README.md#start-one-client)
