# Anectico Fiber middleware

`go.anectico.com/sdk/instrumentation/fiber` (package `anecticofiber`) records one server span per
request, captures handler failures as Issues, and scopes the request's customer identity and
breadcrumbs. It requires Fiber v3; handlers read the request context, with its trace and customer, from
`c.Context()`.

```bash
go get go.anectico.com/sdk/instrumentation/fiber@v1
```

```go
app := fiber.New()
app.Use(anecticofiber.Middleware(client))
```

Options: `WithTrustIncomingIdentity()` (adopt identity baggage only behind a trusted gateway),
`WithSkip(func)` (return true to skip a request, for example a health check), `WithSpanNameFormatter(func)`,
`WithCustomAttributes(func)`, `WithCaptureHeaders(names...)`, `WithSensitiveHeaders(names...)` and
`WithCaptureClientIP()` (records `client.address`; off by default).

Spans use the current HTTP semantic conventions. Final 4xx responses do not create Issues.
A returned handler error is resolved through the application's error handler once; the span name and `http.route` use the matched route template.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).
This module is built on `fiber/v3`. A new Fiber major gets a new module path, for example
`go.anectico.com/sdk/instrumentation/fiber/v4`; this module keeps supporting `fiber/v3`.

MIT licensed; see [LICENSE](./LICENSE).
