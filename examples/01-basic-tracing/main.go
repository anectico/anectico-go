package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	anectico "go.anectico.com/sdk"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func main() {
	fmt.Println("🚀 Anectico Basic Tracing Example")
	fmt.Println("=================================")

	client, err := anectico.New(
		anectico.WithAPIKey(os.Getenv("ANECTICO_INGEST_KEY")),
		anectico.WithServiceName("basic-example"),
	)
	if err != nil {
		panic(fmt.Sprintf("Failed to create client: %v", err))
	}

	defer func() {
		if shutdownErr := client.Shutdown(context.Background()); shutdownErr != nil {
			log.Printf("failed to shut down client: %v", shutdownErr)
		}
	}()
	tracer := anecticootel.Tracer(client)

	fmt.Println("✅ Anectico client initialized")
	fmt.Println()

	fmt.Println("Example 1: Creating a simple trace")
	simpleTrace(tracer)
	fmt.Println()

	fmt.Println("Example 2: Creating nested spans")
	nestedSpans(tracer)
	fmt.Println()

	fmt.Println("Example 3: Adding custom attributes")
	customAttributes(tracer)
	fmt.Println()

	fmt.Println("⏳ Flushing data...")
	if _, err := client.Flush(context.Background()); err != nil {
		log.Printf("failed to flush: %v", err)
	}

	stats := client.Stats()
	fmt.Printf("\n📊 Stats:\n")
	fmt.Printf("   Export failures: %d\n", stats.ExportFailures)
	fmt.Printf("   Spans dropped: %d\n", stats.SpansDropped)

	fmt.Println("\n✅ Trace sent to Anectico!")
	fmt.Println("🔍 Ask your agent for it (\"show the latest traces of basic-example\"), or run:")
	fmt.Println("   anectico traces search --service basic-example")
}

func simpleTrace(tracer trace.Tracer) {
	_, span := tracer.Start(context.Background(), "process_data")
	defer span.End()

	fmt.Println("   Processing data...")
	time.Sleep(100 * time.Millisecond)

	fmt.Println("   ✓ Span created: 'process_data'")
}

func nestedSpans(tracer trace.Tracer) {
	ctx, parentSpan := tracer.Start(context.Background(), "parent_operation")
	defer parentSpan.End()

	fmt.Println("   Started parent span: 'parent_operation'")

	_, childSpan1 := tracer.Start(ctx, "child_operation_1")
	fmt.Println("   ├─ Started child span: 'child_operation_1'")
	time.Sleep(50 * time.Millisecond)
	childSpan1.End()

	_, childSpan2 := tracer.Start(ctx, "child_operation_2")
	fmt.Println("   └─ Started child span: 'child_operation_2'")
	time.Sleep(50 * time.Millisecond)
	childSpan2.End()

	fmt.Println("   ✓ Created hierarchical trace with 3 spans")
}

func customAttributes(tracer trace.Tracer) {
	const (
		exampleOrderID    = 42
		exampleOrderTotal = 199.99
	)

	_, span := tracer.Start(context.Background(), "process_order")
	defer span.End()

	span.SetAttributes(

		attribute.String("user_id", "user_123"),
		attribute.String("user_email", "john@example.com"),

		attribute.Int("order_id", exampleOrderID),
		attribute.Float64("order_total", exampleOrderTotal),
		attribute.String("payment_method", "credit_card"),

		attribute.String("region", "us-west-2"),
		attribute.Bool("is_premium", true),
		attribute.Int("items_count", 3),
	)

	fmt.Println("   Added 8 custom attributes:")
	fmt.Println("   - user_id: user_123")
	fmt.Println("   - user_email: john@example.com")
	fmt.Println("   - order_id: 42")
	fmt.Println("   - order_total: 199.99")
	fmt.Println("   - payment_method: credit_card")
	fmt.Println("   - region: us-west-2")
	fmt.Println("   - is_premium: true")
	fmt.Println("   - items_count: 3")

	time.Sleep(80 * time.Millisecond)

	fmt.Println("   ✓ Span with rich attributes created")
}
