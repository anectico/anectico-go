package anectico

import (
	"go.opentelemetry.io/otel/baggage"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	captureErrorSpanName   = "error.capture"
	captureMessageSpanName = "message.capture"
)

type errorAwareSampler struct {
	base sdktrace.Sampler
}

func newTraceSampler(rootSampleRate float64) sdktrace.Sampler {
	return errorAwareSampler{
		base: sdktrace.ParentBased(sdktrace.TraceIDRatioBased(rootSampleRate)),
	}
}

func (s errorAwareSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if p.ParentContext != nil && baggage.FromContext(p.ParentContext).Member("anectico.diagnostic.required").Value() == "true" {
		return sdktrace.SamplingResult{Decision: sdktrace.Drop}
	}
	if p.Name == captureErrorSpanName || p.Name == captureMessageSpanName {
		return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
	}
	return s.base.ShouldSample(p)
}

func (s errorAwareSampler) Description() string {
	return "errorAware{" + s.base.Description() + "}"
}
