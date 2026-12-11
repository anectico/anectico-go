package bridge

import (
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type State struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Tracer         trace.Tracer
	Meter          metric.Meter
}

type Hooks struct {
	Lookup               func(client any) *State
	TracerProviderOption func(trace.TracerProvider) any
	MeterProviderOption  func(metric.MeterProvider) any
}

var hooks Hooks

func Install(h Hooks) { hooks = h }

func Lookup(client any) *State {
	if hooks.Lookup == nil {
		return nil
	}
	return hooks.Lookup(client)
}

func TracerProviderOption(provider trace.TracerProvider) any {
	return hooks.TracerProviderOption(provider)
}

func MeterProviderOption(provider metric.MeterProvider) any {
	return hooks.MeterProviderOption(provider)
}
