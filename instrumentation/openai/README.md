# Anectico OpenAI middleware

`go.anectico.com/sdk/instrumentation/openai` (package `anecticoopenai`) records every model call a
OpenAI Go client makes as a `gen_ai` span with the request's customer, without changing the
provider's results, errors or streams.

```bash
go get go.anectico.com/sdk/instrumentation/openai@v1
```

```go
ai := openai.NewClient(
	option.WithMiddleware(anecticoopenai.Middleware(client)),
)
```

`option` is `github.com/openai/openai-go/v3/option`. The middleware matches the provider's `option.Middleware` signature and
imports no provider SDK, so it works across provider SDK versions. Prompt and completion text are
recorded only with `WithCaptureContent()`.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).

MIT licensed; see [LICENSE](./LICENSE).
