package anecticootel

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	anectico "go.anectico.com/sdk"
	"go.anectico.com/sdk/internal/bridge"
)

func TracerProvider(client *anectico.Client) trace.TracerProvider {
	if state := bridge.Lookup(client); state != nil && state.TracerProvider != nil {
		return state.TracerProvider
	}
	return tracenoop.NewTracerProvider()
}

func MeterProvider(client *anectico.Client) metric.MeterProvider {
	if state := bridge.Lookup(client); state != nil && state.MeterProvider != nil {
		return state.MeterProvider
	}
	return metricnoop.NewMeterProvider()
}

func Tracer(client *anectico.Client) trace.Tracer {
	if state := bridge.Lookup(client); state != nil && state.Tracer != nil {
		return state.Tracer
	}
	return tracenoop.NewTracerProvider().Tracer("")
}

func Meter(client *anectico.Client) metric.Meter {
	if state := bridge.Lookup(client); state != nil && state.Meter != nil {
		return state.Meter
	}
	return metricnoop.NewMeterProvider().Meter("")
}

func Propagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
}

func SetGlobal(client *anectico.Client) {
	otel.SetTextMapPropagator(Propagator())
	state := bridge.Lookup(client)
	if state == nil {
		return
	}
	if state.TracerProvider != nil {
		otel.SetTracerProvider(state.TracerProvider)
	}
	if state.MeterProvider != nil {
		otel.SetMeterProvider(state.MeterProvider)
	}
}

func WithTracerProvider(provider trace.TracerProvider) anectico.Option {
	option, ok := bridge.TracerProviderOption(provider).(anectico.Option)
	if !ok {
		return nil
	}
	return option
}

func WithMeterProvider(provider metric.MeterProvider) anectico.Option {
	option, ok := bridge.MeterProviderOption(provider).(anectico.Option)
	if !ok {
		return nil
	}
	return option
}
