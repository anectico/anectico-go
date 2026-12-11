# Anectico Anthropic middleware

`go.anectico.com/sdk/instrumentation/anthropic` (package `anecticoanthropic`) records every model call a
Anthropic Go client makes as a `gen_ai` span with the request's customer, without changing the
provider's results, errors or streams.

```bash
go get go.anectico.com/sdk/instrumentation/anthropic@v1
```

```go
ai := anthropic.NewClient(
	option.WithMiddleware(anecticoanthropic.Middleware(client)),
)
```

`option` is `github.com/anthropics/anthropic-sdk-go/option`. The middleware matches the provider's `option.Middleware` signature and
imports no provider SDK, so it works across provider SDK versions. Prompt and completion text are
recorded only with `WithCaptureContent()`.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).

MIT licensed; see [LICENSE](./LICENSE).
