# Anectico Gin middleware

`go.anectico.com/sdk/instrumentation/gin` (package `anecticogin`) records one server span per
request, captures handler failures as Issues, and scopes the request's customer identity and
breadcrumbs. It requires Gin v1.

```bash
go get go.anectico.com/sdk/instrumentation/gin@v1
```

```go
router := gin.Default()
router.Use(anecticogin.Middleware(client, anecticogin.WithSkip(func(c *gin.Context) bool {
	return c.Request.URL.Path == "/healthz"
}))))
```

Options: `WithTrustIncomingIdentity()` (adopt identity baggage only behind a trusted gateway),
`WithSkip(func)` (return true to skip a request, for example a health check), `WithSpanNameFormatter(func)`,
`WithCustomAttributes(func)`, `WithCaptureHeaders(names...)`, `WithSensitiveHeaders(names...)` and
`WithCaptureClientIP()` (records `client.address`; off by default).

Spans use the current HTTP semantic conventions. Final 4xx responses do not create Issues.
Register it after Gin's recovery middleware (the `gin.Default()` order): a recovered panic and `c.Errors` become one stacked `error.capture` occurrence while Gin keeps control of the response.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).
This module's major version follows Gin's major version.

MIT licensed; see [LICENSE](./LICENSE).
