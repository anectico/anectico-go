# Anectico Echo middleware

`go.anectico.com/sdk/instrumentation/echo` (package `anecticoecho`) records one server span per
request, captures handler failures as Issues, and scopes the request's customer identity and
breadcrumbs. It requires Echo v5.4.4 or later.

```bash
go get go.anectico.com/sdk/instrumentation/echo@v1
```

```go
e := echo.New()
e.Use(anecticoecho.Middleware(client))
```

Options: `WithTrustIncomingIdentity()` (adopt identity baggage only behind a trusted gateway),
`WithSkip(func)` (return true to skip a request, for example a health check), `WithSpanNameFormatter(func)`,
`WithCustomAttributes(func)`, `WithCaptureHeaders(names...)`, `WithSensitiveHeaders(names...)` and
`WithCaptureClientIP()` (records `client.address`; off by default).

Spans use the current HTTP semantic conventions. Final 4xx responses do not create Issues.
A returned handler error is resolved through the application's error handler before the span records the final status. Behind a proxy, configure `Echo.IPExtractor` to trust only your own proxies.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).
This module is built on `echo/v5`. A new Echo major gets a new module path, for example
`go.anectico.com/sdk/instrumentation/echo/v6`; this module keeps supporting `echo/v5`.

MIT licensed; see [LICENSE](./LICENSE).
