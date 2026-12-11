package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	anectico "go.anectico.com/sdk"
	anecticogin "go.anectico.com/sdk/instrumentation/gin"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var (
	client *anectico.Client
	tracer trace.Tracer
)

func main() {
	fmt.Println("🌐 Anectico Gin Integration Example")
	fmt.Println("===================================")

	var err error
	client, err = anectico.New(
		anectico.WithAPIKey(os.Getenv("ANECTICO_INGEST_KEY")),
		anectico.WithServiceName("gin-api"),
	)
	if err != nil {
		panic(fmt.Sprintf("Failed to create client: %v", err))
	}
	defer func() {
		if shutdownErr := client.Shutdown(context.Background()); shutdownErr != nil {
			log.Printf("failed to shut down client: %v", shutdownErr)
		}
	}()
	tracer = anecticootel.Tracer(client)

	fmt.Println("✅ Anectico client initialized")
	fmt.Println()

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	router.Use(anecticogin.Middleware(client, anecticogin.WithSkip(func(c *gin.Context) bool { return c.Request.URL.Path == "/health" })))
	router.Use(identifyCustomer())

	router.GET("/users/:id", getUser)
	router.POST("/orders", createOrder)
	router.GET("/health", healthCheck)

	fmt.Println("🚀 Starting Gin server on :8081")
	fmt.Println()
	fmt.Println("Try these commands:")
	fmt.Println("  curl http://localhost:8081/users/123")
	fmt.Println("  curl http://localhost:8081/health")
	fmt.Println("  curl -X POST http://localhost:8081/orders -H 'X-User-ID: user_123' -d '{\"item\":\"book\",\"quantity\":2}'")
	fmt.Println()
	fmt.Println("Press Ctrl+C to stop")
	fmt.Println()

	if err := router.Run(":8081"); err != nil {
		panic(err)
	}
}

func identifyCustomer() gin.HandlerFunc {
	return func(c *gin.Context) {
		if userID := c.GetHeader("X-User-ID"); userID != "" {
			c.Request = c.Request.WithContext(anectico.ContextWithDistinctID(c.Request.Context(), userID))
		}
		c.Next()
	}
}

func getUser(c *gin.Context) {
	userID := c.Param("id")

	_, span := tracer.Start(c.Request.Context(), "db.query.users")
	span.SetAttributes(
		attribute.String("db.operation", "SELECT"),
		attribute.String("db.table", "users"),
		attribute.String("user.id", userID),
	)
	defer span.End()

	time.Sleep(20 * time.Millisecond)

	user := map[string]any{
		"id":       userID,
		"username": "john_doe",
		"email":    "john@example.com",
	}

	c.JSON(http.StatusOK, user)
}

func createOrder(c *gin.Context) {
	var order map[string]any
	if err := c.ShouldBindJSON(&order); err != nil {
		client.CaptureError(c.Request.Context(), err,
			anectico.WithErrorLevel(anectico.ErrorLevelWarning),
			anectico.WithTags(map[string]string{
				"error_type": "validation",
			}),
		)
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request body"})
		return
	}

	ctx := c.Request.Context()

	_, validateSpan := tracer.Start(ctx, "inventory.validate")
	validateSpan.SetAttributes(
		attribute.String("item", fmt.Sprintf("%v", order["item"])),
	)
	time.Sleep(30 * time.Millisecond)
	validateSpan.End()

	_, paymentSpan := tracer.Start(ctx, "payment.charge")
	paymentSpan.SetAttributes(
		attribute.String("payment_method", "credit_card"),
	)
	time.Sleep(50 * time.Millisecond)
	paymentSpan.End()

	if order["item"] == "out-of-stock" {
		_ = c.Error(errors.New("inventory: item is out of stock"))
		c.JSON(http.StatusConflict, gin.H{"error": "Item is out of stock"})
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"order_id": "order_123",
		"status":   "confirmed",
	})
}

func healthCheck(c *gin.Context) {
	stats := client.Stats()
	lastExportError := ""
	if stats.LastExportError != nil {
		lastExportError = stats.LastExportError.Error()
	}

	c.JSON(http.StatusOK, gin.H{
		"status":            "healthy",
		"errors_captured":   stats.ErrorsCaptured,
		"export_failures":   stats.ExportFailures,
		"last_export_error": lastExportError,
	})
}
