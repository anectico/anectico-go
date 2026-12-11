package anectico

import (
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"

	"go.anectico.com/sdk/internal/bridge"
)

func init() {
	bridge.Install(bridge.Hooks{
		Lookup: func(value any) *bridge.State {
			c, ok := value.(*Client)
			if !ok || c == nil {
				return nil
			}
			return c.bridgeState()
		},
		TracerProviderOption: func(provider trace.TracerProvider) any {
			return withTracerProvider(provider)
		},
		MeterProviderOption: func(provider metric.MeterProvider) any {
			return Option(func(c *config) error {
				if provider == nil {
					return errNilProvider
				}
				c.meterProvider = provider
				return nil
			})
		},
	})
}

func (c *Client) bridgeState() *bridge.State {
	state := &bridge.State{TracerProvider: c.tracerProvider, MeterProvider: c.meterProvider}
	if c.tracerProvider != nil {
		state.Tracer = c.modelTracer()
	}
	if c.meterProvider != nil {
		state.Meter = c.meterProvider.Meter(c.cfg.serviceName, metric.WithInstrumentationVersion(Version))
	} else {
		state.Meter = metricnoop.NewMeterProvider().Meter(c.cfg.serviceName)
	}
	return state
}

func withTracerProvider(provider trace.TracerProvider) Option {
	return func(c *config) error {
		if provider == nil {
			return errNilProvider
		}
		c.tracerProvider = provider
		return nil
	}
}
