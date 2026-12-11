package anecticogrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	anectico "go.anectico.com/sdk"
	anecticootel "go.anectico.com/sdk/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type metadataCarrier struct {
	md metadata.MD
}

func (c metadataCarrier) Get(key string) string {
	if v := c.md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

func (c metadataCarrier) Set(key, value string) { c.md.Set(key, value) }

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c.md))
	for k := range c.md {
		keys = append(keys, k)
	}
	return keys
}

var _ propagation.TextMapCarrier = metadataCarrier{}

func extractIncoming(ctx context.Context, trustIncomingIdentity bool) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		md = metadata.MD{}
	}
	ctx = anecticootel.Propagator().Extract(ctx, metadataCarrier{md: md})
	ctx = anectico.ContextWithBreadcrumbs(ctx)
	if trustIncomingIdentity {
		return anectico.AdoptDistinctIDFromBaggage(ctx)
	}
	return anectico.DiscardDistinctIDFromBaggage(ctx)
}

func injectOutgoing(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	anecticootel.Propagator().Inject(ctx, metadataCarrier{md: md})
	return metadata.NewOutgoingContext(ctx, md)
}

type Option func(*serverOptions)

type serverOptions struct {
	trustIncomingIdentity bool
	captureMetadata       []string
}

func WithTrustIncomingIdentity() Option {
	return func(o *serverOptions) { o.trustIncomingIdentity = true }
}

func WithCaptureMetadata(keys ...string) Option {
	return func(o *serverOptions) { o.captureMetadata = append(o.captureMetadata, keys...) }
}

type ClientOption func(*clientOptions)

type clientOptions struct{}

func applyClientOptions(opts []ClientOption) {
	var o clientOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
}

func applyOptions(opts []Option) serverOptions {
	var o serverOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

var sensitiveMetadata = map[string]struct{}{
	"authorization":             {},
	"cookie":                    {},
	"set-cookie":                {},
	"x-api-key":                 {},
	"x-anectico-api-key":        {},
	"baggage":                   {},
	"traceparent":               {},
	"tracestate":                {},
	"grpcgateway-cookie":        {},
	"grpcgateway-authorization": {},
}

func captureIncomingMetadata(ctx context.Context, span trace.Span, allowlist []string) {
	if len(allowlist) == 0 {
		return
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return
	}
	for _, configuredKey := range allowlist {
		key := strings.ToLower(strings.TrimSpace(configuredKey))
		if key == "" {
			continue
		}
		if _, sensitive := sensitiveMetadata[key]; sensitive {
			span.SetAttributes(attribute.String("rpc.metadata."+key, "[REDACTED]"))
			continue
		}
		if values := md.Get(key); len(values) > 0 {
			span.SetAttributes(attribute.StringSlice("rpc.metadata."+key, values))
		}
	}
}

func UnaryServerInterceptor(client *anectico.Client, options ...Option) grpc.UnaryServerInterceptor {
	opts := applyOptions(options)
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()

		ctx = extractIncoming(ctx, opts.trustIncomingIdentity)

		ctx, span := anecticootel.Tracer(client).Start(ctx, info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
		)
		defer span.End()

		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", info.FullMethod),
			attribute.String("rpc.method", info.FullMethod),
		)

		if p, ok := peer.FromContext(ctx); ok {
			span.SetAttributes(
				attribute.String("net.peer.address", p.Addr.String()),
			)
		}

		captureIncomingMetadata(ctx, span, opts.captureMetadata)

		resp, err := handler(ctx, req)

		duration := time.Since(start)
		span.SetAttributes(attribute.Int64("rpc.duration_ms", duration.Milliseconds()))

		if err != nil {
			grpcStatus := rpcStatusFromError(err)
			span.SetStatus(codes.Error, grpcStatus.Message())
			span.SetAttributes(
				attribute.String("rpc.grpc.status_code", grpcStatus.Code().String()),
				attribute.Int("rpc.grpc.status_code_int", int(grpcStatus.Code())),
			)

			applyServerRPCIssuePolicy(
				ctx,
				client,
				span,
				info.FullMethod,
				err,
				grpcStatus.Code(),
			)

			span.AddEvent("exception", trace.WithAttributes(
				attribute.String("exception.type", fmt.Sprintf("%T", err)),
				attribute.String("exception.message", err.Error()),
				attribute.String("grpc.status_code", grpcStatus.Code().String()),
			))
		} else {
			span.SetStatus(codes.Ok, "")
			span.SetAttributes(attribute.String("rpc.grpc.status_code", "OK"))
		}

		return resp, err
	}
}

func StreamServerInterceptor(client *anectico.Client, options ...Option) grpc.StreamServerInterceptor {
	opts := applyOptions(options)
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		start := time.Now()

		ctx := extractIncoming(ss.Context(), opts.trustIncomingIdentity)

		ctx, span := anecticootel.Tracer(client).Start(ctx, info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
		)
		defer span.End()

		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", info.FullMethod),
			attribute.String("rpc.method", info.FullMethod),
			attribute.Bool("rpc.grpc.is_client_stream", info.IsClientStream),
			attribute.Bool("rpc.grpc.is_server_stream", info.IsServerStream),
		)
		captureIncomingMetadata(ctx, span, opts.captureMetadata)

		wrapped := &wrappedServerStream{
			ServerStream: ss,
			ctx:          ctx,
		}

		err := handler(srv, wrapped)

		duration := time.Since(start)
		span.SetAttributes(attribute.Int64("rpc.duration_ms", duration.Milliseconds()))

		if err != nil {
			grpcStatus := rpcStatusFromError(err)
			span.SetStatus(codes.Error, grpcStatus.Message())
			span.SetAttributes(
				attribute.String("rpc.grpc.status_code", grpcStatus.Code().String()),
			)

			applyServerRPCIssuePolicy(
				ctx,
				client,
				span,
				info.FullMethod,
				err,
				grpcStatus.Code(),
			)
		} else {
			span.SetStatus(codes.Ok, "")
			span.SetAttributes(attribute.String("rpc.grpc.status_code", "OK"))
		}

		return err
	}
}

func UnaryClientInterceptor(client *anectico.Client, opts ...ClientOption) grpc.UnaryClientInterceptor {
	applyClientOptions(opts)
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		start := time.Now()

		ctx, span := anecticootel.Tracer(client).Start(ctx, method,
			trace.WithSpanKind(trace.SpanKindClient),
		)
		defer span.End()

		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", method),
			attribute.String("rpc.method", method),
			attribute.String("net.peer.name", cc.Target()),
		)

		ctx = injectOutgoing(ctx)

		err := invoker(ctx, method, req, reply, cc, opts...)

		duration := time.Since(start)
		span.SetAttributes(attribute.Int64("rpc.duration_ms", duration.Milliseconds()))

		if err != nil {
			grpcStatus := rpcStatusFromError(err)
			span.SetStatus(codes.Error, grpcStatus.Message())
			span.SetAttributes(
				attribute.String("rpc.grpc.status_code", grpcStatus.Code().String()),
				attribute.Bool("anectico.issue.suppressed", true),
			)
		} else {
			span.SetStatus(codes.Ok, "")
			span.SetAttributes(attribute.String("rpc.grpc.status_code", "OK"))
		}

		return err
	}
}

func StreamClientInterceptor(client *anectico.Client, opts ...ClientOption) grpc.StreamClientInterceptor {
	applyClientOptions(opts)
	return func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		start := time.Now()

		ctx, span := anecticootel.Tracer(client).Start(ctx, method,
			trace.WithSpanKind(trace.SpanKindClient),
		)

		span.SetAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", method),
			attribute.String("rpc.method", method),
			attribute.String("net.peer.name", cc.Target()),
			attribute.Bool("rpc.grpc.is_client_stream", desc.ClientStreams),
			attribute.Bool("rpc.grpc.is_server_stream", desc.ServerStreams),
		)

		ctx = injectOutgoing(ctx)

		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			duration := time.Since(start)
			span.SetAttributes(attribute.Int64("rpc.duration_ms", duration.Milliseconds()))
			grpcStatus := rpcStatusFromError(err)
			span.SetStatus(codes.Error, grpcStatus.Message())
			span.SetAttributes(
				attribute.String("rpc.grpc.status_code", grpcStatus.Code().String()),
				attribute.Bool("anectico.issue.suppressed", true),
			)
			span.End()

			return nil, err
		}

		wrapped := &wrappedClientStream{
			ClientStream: stream,
			ctx:          ctx,
			desc:         desc,
			span:         span,
			start:        start,
			done:         make(chan struct{}),
		}
		wrapped.watchCancellation()
		return wrapped, nil
	}
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

type wrappedClientStream struct {
	grpc.ClientStream
	ctx   context.Context
	desc  *grpc.StreamDesc
	span  trace.Span
	start time.Time

	finishOnce sync.Once
	done       chan struct{}
}

func (w *wrappedClientStream) RecvMsg(m any) error {
	err := w.ClientStream.RecvMsg(m)
	switch {
	case errors.Is(err, io.EOF):
		w.finish(nil)
	case err != nil:
		w.finish(err)
	case !w.desc.ServerStreams:

		w.finish(nil)
	}
	return err
}

func (w *wrappedClientStream) Header() (metadata.MD, error) {
	md, err := w.ClientStream.Header()
	if err != nil {
		w.finish(err)
	}
	return md, err
}

func (w *wrappedClientStream) SendMsg(m any) error {
	err := w.ClientStream.SendMsg(m)
	if err != nil {
		w.finish(err)
	}
	return err
}

func (w *wrappedClientStream) CloseSend() error {
	err := w.ClientStream.CloseSend()
	if err != nil {
		w.finish(err)
	}
	return err
}

func (w *wrappedClientStream) watchCancellation() {
	if w.ctx.Done() == nil {
		return
	}
	go func() {
		select {
		case <-w.ctx.Done():
			w.finish(w.ctx.Err())
		case <-w.done:
		}
	}()
}

func (w *wrappedClientStream) finish(err error) {
	w.finishOnce.Do(func() {
		close(w.done)
		w.span.SetAttributes(
			attribute.Int64("rpc.duration_ms", time.Since(w.start).Milliseconds()),
		)

		if err == nil {
			w.span.SetStatus(codes.Ok, "")
			w.span.SetAttributes(attribute.String("rpc.grpc.status_code", "OK"))
		} else {
			grpcStatus := rpcStatusFromError(err)
			w.span.SetStatus(codes.Error, grpcStatus.Message())
			w.span.SetAttributes(
				attribute.String("rpc.grpc.status_code", grpcStatus.Code().String()),
				attribute.Bool("anectico.issue.suppressed", true),
			)
		}

		w.span.End()
	})
}

func rpcStatusFromError(err error) *status.Status {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err)
	}
	return status.Convert(err)
}

func shouldCaptureServerRPCError(code grpcCodes.Code) bool {
	switch code {
	case grpcCodes.Unknown,
		grpcCodes.ResourceExhausted,
		grpcCodes.Unimplemented,
		grpcCodes.Internal,
		grpcCodes.Unavailable,
		grpcCodes.DataLoss:
		return true
	default:
		return false
	}
}

func applyServerRPCIssuePolicy(
	ctx context.Context,
	client *anectico.Client,
	span trace.Span,
	method string,
	err error,
	code grpcCodes.Code,
) {
	if !shouldCaptureServerRPCError(code) {
		span.SetAttributes(attribute.Bool("anectico.issue.suppressed", true))
		return
	}

	errorID := safeCaptureRPCError(ctx, client, err,
		anectico.WithTags(map[string]string{
			"rpc.method":      method,
			"rpc.status_code": code.String(),
		}),
	)
	if errorID == "" {
		return
	}
	span.SetAttributes(
		attribute.String("error.id", errorID),
		attribute.Bool("anectico.issue.suppressed", true),
	)
}

func safeCaptureRPCError(
	ctx context.Context,
	client *anectico.Client,
	err error,
	opts ...anectico.ErrorOption,
) (errorID string) {
	defer func() {
		if recover() != nil {
			errorID = ""
		}
	}()
	return client.CaptureError(ctx, err, opts...)
}

func ServerOptions(client *anectico.Client, options ...Option) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(UnaryServerInterceptor(client, options...)),
		grpc.ChainStreamInterceptor(StreamServerInterceptor(client, options...)),
	}
}

func DialOptions(client *anectico.Client, opts ...ClientOption) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithUnaryInterceptor(UnaryClientInterceptor(client, opts...)),
		grpc.WithStreamInterceptor(StreamClientInterceptor(client, opts...)),
	}
}
