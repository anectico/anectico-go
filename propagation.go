package anectico

import (
	"net/http"

	"go.anectico.com/sdk/internal/httpurl"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const httpIssueSuppressedAttribute = "anectico.issue.suppressed"

func (c *Client) WrapHTTPClient(httpClient *http.Client) *http.Client {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	wrapped := *httpClient
	wrapped.Transport = c.WrapHTTPTransport(httpClient.Transport)
	return &wrapped
}

func (c *Client) WrapHTTPTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	opts := []otelhttp.Option{
		otelhttp.WithPropagators(propagator()),
		otelhttp.WithSpanOptions(trace.WithAttributes(attribute.Bool(httpIssueSuppressedAttribute, true))),
	}
	if c.tracerProvider != nil {
		opts = append(opts, otelhttp.WithTracerProvider(c.tracerProvider))
	}
	if c.meterProvider != nil {
		opts = append(opts, otelhttp.WithMeterProvider(c.meterProvider))
	}
	return otelhttp.NewTransport(redactingHTTPTransport{base: base}, opts...)
}

type redactingHTTPTransport struct {
	base http.RoundTripper
}

func (t redactingHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	trace.SpanFromContext(req.Context()).SetAttributes(attribute.String("url.full", httpurl.Sanitize(req.URL.String())))
	return t.base.RoundTrip(req)
}
