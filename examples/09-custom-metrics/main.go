package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	anectico "go.anectico.com/sdk"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	cpuUsageBase  = 45.0
	cpuUsageRange = 20.0

	latencyBaseMS  = 50.0
	latencyRangeMS = 200.0
)

func main() {
	fmt.Println("📊 Anectico Custom Metrics Example")
	fmt.Println("==================================")

	client, err := anectico.New(
		anectico.WithAPIKey(os.Getenv("ANECTICO_INGEST_KEY")),
		anectico.WithServiceName("metrics-example"),
	)
	if err != nil {
		panic(fmt.Sprintf("Failed to create client: %v", err))
	}
	defer func() {
		if shutdownErr := client.Shutdown(context.Background()); shutdownErr != nil {
			log.Printf("failed to shut down client: %v", shutdownErr)
		}
	}()

	fmt.Println("✅ Anectico client initialized")
	fmt.Println()

	meter := anecticootel.Meter(client)
	ctx := context.Background()

	counterExample(ctx, meter)
	gaugeExample(ctx, meter)
	histogramExample(ctx, meter)
	businessMetricsExample(ctx, meter)

	fmt.Println("⏳ Flushing metrics...")
	if _, err := client.Flush(ctx); err != nil {
		log.Printf("failed to flush: %v", err)
	}

	stats := client.Stats()
	fmt.Printf("\n📊 Stats:\n")
	fmt.Printf("   Export failures: %d\n", stats.ExportFailures)
	fmt.Printf("   Metrics dropped: %d\n", stats.MetricsDropped)

	fmt.Println("\n✅ Metrics sent to Anectico!")
	fmt.Println("🔍 Ask your agent for them, or run: anectico metrics list")
}

func counterExample(ctx context.Context, meter metric.Meter) {
	fmt.Println("Example 1: Counter Metrics")
	counter, err := meter.Int64Counter(
		"http.requests",
		metric.WithDescription("Number of HTTP requests"),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		log.Fatalf("failed to create counter: %v", err)
	}

	for i := 0; i < 5; i++ {
		counter.Add(ctx, 1, metric.WithAttributes(
			attribute.String("method", "GET"),
			attribute.String("endpoint", "/api/users"),
			attribute.Int("status", 200),
		))
		fmt.Printf("   ✓ Request counted: GET /api/users - 200\n")
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Println()
}

func gaugeExample(ctx context.Context, meter metric.Meter) {
	fmt.Println("Example 2: Gauge Metrics")
	cpuGauge, err := meter.Float64Gauge(
		"system.cpu.usage",
		metric.WithDescription("Current CPU usage percentage"),
		metric.WithUnit("%"),
	)
	if err != nil {
		log.Fatalf("failed to create gauge: %v", err)
	}

	for i := 0; i < 5; i++ {

		usage := cpuUsageBase + rand.Float64()*cpuUsageRange //nolint:gosec // demo-only simulated value, not security-sensitive
		cpuGauge.Record(ctx, usage, metric.WithAttributes(
			attribute.String("core", "0"),
		))
		fmt.Printf("   ✓ CPU usage: %.1f%%\n", usage)
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Println()
}

func histogramExample(ctx context.Context, meter metric.Meter) {
	fmt.Println("Example 3: Histogram Metrics")
	latencyHistogram, err := meter.Float64Histogram(
		"http.request.duration",
		metric.WithDescription("HTTP request latency"),
		metric.WithUnit("ms"),
	)
	if err != nil {
		log.Fatalf("failed to create histogram: %v", err)
	}

	for i := 0; i < 10; i++ {

		latency := latencyBaseMS + rand.Float64()*latencyRangeMS //nolint:gosec // demo-only simulated value, not security-sensitive
		latencyHistogram.Record(ctx, latency, metric.WithAttributes(
			attribute.String("endpoint", "/api/orders"),
			attribute.String("method", "POST"),
		))
		fmt.Printf("   ✓ Request latency: %.1fms\n", latency)
		time.Sleep(50 * time.Millisecond)
	}
	fmt.Println()
}

func businessMetricsExample(ctx context.Context, meter metric.Meter) {
	fmt.Println("Example 4: Business Metrics")
	revenueCounter, err := meter.Float64Counter(
		"business.revenue",
		metric.WithDescription("Total revenue"),
		metric.WithUnit("USD"),
	)
	if err != nil {
		log.Fatalf("failed to create revenue counter: %v", err)
	}

	orders := []struct {
		amount   float64
		product  string
		customer string
	}{
		{99.99, "premium_plan", "customer_1"},
		{49.99, "basic_plan", "customer_2"},
		{199.99, "enterprise_plan", "customer_3"},
	}

	for _, order := range orders {
		revenueCounter.Add(ctx, order.amount, metric.WithAttributes(
			attribute.String("product", order.product),
			attribute.String("customer_segment", "paid"),
		))
		fmt.Printf("   ✓ Revenue: $%.2f (%s)\n", order.amount, order.product)
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Println()
}
