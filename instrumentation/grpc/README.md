# Anectico gRPC interceptors

`go.anectico.com/sdk/instrumentation/grpc` (package `anecticogrpc`) is its own module, so
applications that do not use gRPC do not depend on it. It records server and client spans, propagates W3C trace context and the
request's customer identity in metadata, and captures unexpected server failures as Issues.

```bash
go get go.anectico.com/sdk/instrumentation/grpc@v1
```

```go
server := grpc.NewServer(anecticogrpc.ServerOptions(client)...)
conn, err := grpc.NewClient(target, anecticogrpc.DialOptions(client)...)
```

`UnaryServerInterceptor`, `StreamServerInterceptor`, `UnaryClientInterceptor` and
`StreamClientInterceptor` are available for your own interceptor chains. Server options:
`WithTrustIncomingIdentity()` (adopt identity baggage only behind a trusted gateway) and
`WithCaptureMetadata(keys...)` (an explicit allowlist; credentials and trace headers are always
redacted).
The client interceptors and `DialOptions` take `...ClientOption`, a separate type, so a server option
cannot be passed to the client side.

The server interceptors capture one Issue occurrence for `Unknown`, `ResourceExhausted`,
`Unimplemented`, `Internal`, `Unavailable` and `DataLoss`; cancellation, deadlines and caller
errors remain error-status spans. Client transport failures never create Issues.

The API reference is [anectico.com/docs/reference/go-sdk](https://anectico.com/docs/reference/go-sdk#framework-and-model-provider-packages).

MIT licensed; see [LICENSE](./LICENSE).
