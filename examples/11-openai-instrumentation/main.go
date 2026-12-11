package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	anthropicoption "github.com/anthropics/anthropic-sdk-go/option"
	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"

	anectico "go.anectico.com/sdk"
	anecticoanthropic "go.anectico.com/sdk/instrumentation/anthropic"
	anecticoopenai "go.anectico.com/sdk/instrumentation/openai"
)

func runOpenAI(ctx context.Context, tc *anectico.Client) {
	openaiKey := os.Getenv("OPENAI_API_KEY")
	oaClient := openai.NewClient(
		option.WithAPIKey(openaiKey),
		option.WithMiddleware(anecticoopenai.Middleware(tc, anecticoopenai.WithCaptureContent())),
	)

	fmt.Println("\n[OpenAI] middleware configured — every call of this client is recorded")

	if openaiKey == "" {
		fmt.Println("  OPENAI_API_KEY not set — skipping live call (build verification only)")
		return
	}

	start := time.Now()
	resp, err := oaClient.Chat.Completions.New(ctx, openai.ChatCompletionNewParams{
		Model: cmp.Or(os.Getenv("OPENAI_MODEL"), "gpt-5.1"),
		Messages: []openai.ChatCompletionMessageParamUnion{
			openai.UserMessage("What is observability? One sentence."),
		},
	})
	if err != nil {
		log.Printf("OpenAI call failed: %v", err)
		return
	}
	fmt.Printf("  Model:   %s\n", resp.Model)
	fmt.Printf("  Tokens:  prompt=%d completion=%d\n",
		resp.Usage.PromptTokens, resp.Usage.CompletionTokens)
	fmt.Printf("  Answer:  %s\n", resp.Choices[0].Message.Content)
	fmt.Printf("  Latency: %v  (span recorded in Anectico)\n", time.Since(start).Round(time.Millisecond))
}

func runAnthropic(ctx context.Context, tc *anectico.Client) {
	anthropicKey := os.Getenv("ANTHROPIC_API_KEY")
	acClient := anthropic.NewClient(
		anthropicoption.WithAPIKey(anthropicKey),
		anthropicoption.WithMiddleware(anecticoanthropic.Middleware(tc, anecticoanthropic.WithCaptureContent())),
	)

	fmt.Println("\n[Anthropic] middleware configured — Messages calls are recorded")

	if anthropicKey == "" {
		fmt.Println("  ANTHROPIC_API_KEY not set — skipping live call (build verification only)")
		return
	}

	start := time.Now()
	acResp, err := acClient.Messages.New(ctx, anthropic.MessageNewParams{
		Model:     anthropic.ModelClaudeSonnet4_5,
		MaxTokens: 256,
		Messages: []anthropic.MessageParam{
			anthropic.NewUserMessage(anthropic.NewTextBlock("Explain distributed tracing. One sentence.")),
		},
	})
	if err != nil {
		log.Printf("Anthropic call failed: %v", err)
		return
	}
	var text string
	for i := range acResp.Content {
		if acResp.Content[i].Type == "text" {
			text = acResp.Content[i].Text
		}
	}
	fmt.Printf("  Model:   %s\n", acResp.Model)
	fmt.Printf("  Tokens:  input=%d output=%d\n",
		acResp.Usage.InputTokens, acResp.Usage.OutputTokens)
	fmt.Printf("  Answer:  %s\n", text)
	fmt.Printf("  Latency: %v  (span recorded in Anectico)\n", time.Since(start).Round(time.Millisecond))
}

func main() {
	fmt.Println("Anectico OpenAI / Anthropic Auto-Instrumentation Example")
	fmt.Println("======================================================")

	ctx := context.Background()

	apiKey := os.Getenv("ANECTICO_INGEST_KEY")
	if apiKey == "" {
		fmt.Fprintln(os.Stderr, "ANECTICO_INGEST_KEY is not set")
		os.Exit(1)
	}
	tc, err := anectico.New(
		anectico.WithAPIKey(apiKey),
		anectico.WithServiceName("openai-instrumentation-example"),
		anectico.WithEnvironment("development"),
	)
	if err != nil {
		log.Fatalf("failed to create Anectico client: %v", err)
	}
	defer func() {
		if shutdownErr := tc.Shutdown(ctx); shutdownErr != nil {
			log.Printf("failed to shut down Anectico client: %v", shutdownErr)
		}
	}()

	ctx = anectico.ContextWithDistinctID(ctx, "dev-user-example")

	runOpenAI(ctx, tc)
	runAnthropic(ctx, tc)

	fmt.Println("\nDone. Ask your agent to list the recorded agent runs; it links to each run's page.")
}
