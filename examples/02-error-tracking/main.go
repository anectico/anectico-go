package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	anectico "go.anectico.com/sdk"
)

const examplePaymentAmount = 99.99

func main() {
	fmt.Println("🐛 Anectico Error Tracking Example")
	fmt.Println("==================================")

	client, err := anectico.New(
		anectico.WithAPIKey(os.Getenv("ANECTICO_INGEST_KEY")),
		anectico.WithServiceName("error-tracking-example"),
		anectico.WithErrorsSampleRate(1.0),
	)
	if err != nil {
		panic(fmt.Sprintf("Failed to create client: %v", err))
	}

	defer func() {
		if shutdownErr := client.Shutdown(context.Background()); shutdownErr != nil {
			log.Printf("failed to shut down client: %v", shutdownErr)
		}
	}()

	fmt.Println("✅ Anectico client initialized with error tracking")
	fmt.Println()

	fmt.Println("Example 1: Capturing a basic error")
	basicErrorCapture(client)
	fmt.Println()

	fmt.Println("Example 2: Error with tags and extra data")
	errorWithContext(client)
	fmt.Println()

	fmt.Println("Example 3: Error with user context")
	errorWithUser(client)
	fmt.Println()

	fmt.Println("Example 4: Different error severity levels")
	errorLevels(client)
	fmt.Println()

	fmt.Println("Example 5: Capturing informational messages")
	captureMessages(client)
	fmt.Println()

	fmt.Println("⏳ Flushing errors...")
	if _, err := client.Flush(context.Background()); err != nil {
		log.Printf("failed to flush: %v", err)
	}

	stats := client.Stats()
	fmt.Printf("\n📊 Stats:\n")
	fmt.Printf("   Errors captured: %d\n", stats.ErrorsCaptured)
	fmt.Printf("   Export failures: %d\n", stats.ExportFailures)

	fmt.Println("\n✅ Errors sent to Anectico!")
	fmt.Println("🔍 Ask your agent for them (\"what errors came in during the last hour?\"), or run:")
	fmt.Println("   anectico issues list")
}

func basicErrorCapture(client *anectico.Client) {
	err := processPayment()
	if err != nil {
		errorID := client.CaptureError(context.Background(), err)
		fmt.Printf("   ✓ Error captured with ID: %s\n", errorID)
		fmt.Printf("   Error: %v\n", err)
	}
}

func errorWithContext(client *anectico.Client) {
	err := chargeCard("card_123", examplePaymentAmount)
	if err != nil {
		errorID := client.CaptureError(context.Background(), err,
			anectico.WithErrorLevel(anectico.ErrorLevelError),
			anectico.WithTags(map[string]string{
				"payment_method": "credit_card",
				"currency":       "USD",
				"gateway":        "stripe",
			}),
			anectico.WithExtras(map[string]any{
				"amount":         examplePaymentAmount,
				"card_id":        "card_123",
				"attempt":        1,
				"transaction_id": "txn_abc123",
			}),
		)
		fmt.Printf("   ✓ Error captured with ID: %s\n", errorID)
		fmt.Printf("   Tags: payment_method=credit_card, currency=USD, gateway=stripe\n")
		fmt.Printf("   Extra: amount=99.99, card_id=card_123, attempt=1\n")
	}
}

func errorWithUser(client *anectico.Client) {
	ctx := anectico.ContextWithDistinctID(context.Background(), "user_12345")

	err := accessPremiumFeature()
	if err != nil {
		errorID := client.CaptureError(ctx, err,
			anectico.WithErrorLevel(anectico.ErrorLevelWarning),
			anectico.WithTags(map[string]string{"segment": "premium"}),
		)
		fmt.Printf("   ✓ Error captured with ID: %s\n", errorID)
		fmt.Printf("   User: user_12345\n")
		fmt.Printf("   Segment: premium\n")
	}
}

func errorLevels(client *anectico.Client) {
	ctx := context.Background()

	debugErr := errors.New("cache miss")
	debugID := client.CaptureError(ctx, debugErr,
		anectico.WithErrorLevel(anectico.ErrorLevelDebug),
		anectico.WithTags(map[string]string{"cache_key": "user:123"}),
	)
	fmt.Printf("   ✓ Debug error: %s\n", debugID)

	const currentRate = 950
	warnErr := errors.New("API rate limit approaching")
	warnID := client.CaptureError(ctx, warnErr,
		anectico.WithErrorLevel(anectico.ErrorLevelWarning),
		anectico.WithExtras(map[string]any{"current_rate": currentRate, "limit": 1000}),
	)
	fmt.Printf("   ✓ Warning error: %s\n", warnID)

	errorErr := errors.New("payment processing failed")
	errorID := client.CaptureError(ctx, errorErr,
		anectico.WithErrorLevel(anectico.ErrorLevelError),
	)
	fmt.Printf("   ✓ Error level: %s\n", errorID)

	fatalErr := errors.New("database connection lost")
	fatalID := client.CaptureError(ctx, fatalErr,
		anectico.WithErrorLevel(anectico.ErrorLevelFatal),
	)
	fmt.Printf("   ✓ Fatal error: %s\n", fatalID)
}

func captureMessages(client *anectico.Client) {
	ctx := context.Background()

	infoID := client.CaptureMessage(ctx, "User completed checkout",
		anectico.WithErrorLevel(anectico.ErrorLevelInfo),
		anectico.WithTags(map[string]string{
			"checkout_flow": "express",
			"cart_size":     "3",
		}),
	)
	fmt.Printf("   ✓ Info message: %s\n", infoID)

	const slowQueryTimeMS = 2500
	warnID := client.CaptureMessage(ctx, "Slow database query detected",
		anectico.WithErrorLevel(anectico.ErrorLevelWarning),
		anectico.WithExtras(map[string]any{"query_time_ms": slowQueryTimeMS, "threshold_ms": 1000}),
	)
	fmt.Printf("   ✓ Warning message: %s\n", warnID)
}

func processPayment() error {
	return errors.New("insufficient funds")
}

func chargeCard(cardID string, amount float64) error {
	return fmt.Errorf("card declined: %s", cardID)
}

func accessPremiumFeature() error {
	return errors.New("feature requires enterprise plan")
}
