package anectico

import (
	"context"

	"go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
)

type exportObserver interface {
	exportSucceeded(signal string, items int)

	exportFailed(signal string, items int, err error)
}

func reportExport(observer exportObserver, signal string, items int, err error) {
	if err != nil {
		observer.exportFailed(signal, items, err)
		return
	}
	observer.exportSucceeded(signal, items)
}

type observedSpanExporter struct {
	trace.SpanExporter
	observer exportObserver
}

func observeSpanExporter(exporter trace.SpanExporter, observer exportObserver) trace.SpanExporter {
	if observer == nil {
		return exporter
	}
	return &observedSpanExporter{SpanExporter: exporter, observer: observer}
}

func (e *observedSpanExporter) ExportSpans(ctx context.Context, spans []trace.ReadOnlySpan) error {
	err := e.SpanExporter.ExportSpans(ctx, spans)
	if err == nil && len(spans) == 0 {
		return nil
	}
	reportExport(e.observer, signalTraces, len(spans), err)
	return err
}

type observedLogExporter struct {
	log.Exporter
	observer exportObserver
}

func observeLogExporter(exporter log.Exporter, observer exportObserver) log.Exporter {
	if observer == nil {
		return exporter
	}
	return &observedLogExporter{Exporter: exporter, observer: observer}
}

func (e *observedLogExporter) Export(ctx context.Context, records []log.Record) error {
	err := e.Exporter.Export(ctx, records)
	if err == nil && len(records) == 0 {
		return nil
	}
	reportExport(e.observer, signalLogs, len(records), err)
	return err
}

type observedMetricExporter struct {
	metric.Exporter
	observer exportObserver
}

func observeMetricExporter(exporter metric.Exporter, observer exportObserver) metric.Exporter {
	if observer == nil {
		return exporter
	}
	return &observedMetricExporter{Exporter: exporter, observer: observer}
}

func (e *observedMetricExporter) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	err := e.Exporter.Export(ctx, data)
	reportExport(e.observer, signalMetrics, metricDataPoints(data), err)
	return err
}

func metricDataPoints(data *metricdata.ResourceMetrics) int {
	if data == nil {
		return 0
	}
	points := 0
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch aggregation := m.Data.(type) {
			case metricdata.Gauge[int64]:
				points += len(aggregation.DataPoints)
			case metricdata.Gauge[float64]:
				points += len(aggregation.DataPoints)
			case metricdata.Sum[int64]:
				points += len(aggregation.DataPoints)
			case metricdata.Sum[float64]:
				points += len(aggregation.DataPoints)
			case metricdata.Histogram[int64]:
				points += len(aggregation.DataPoints)
			case metricdata.Histogram[float64]:
				points += len(aggregation.DataPoints)
			case metricdata.ExponentialHistogram[int64]:
				points += len(aggregation.DataPoints)
			case metricdata.ExponentialHistogram[float64]:
				points += len(aggregation.DataPoints)
			case metricdata.Summary:
				points += len(aggregation.DataPoints)
			}
		}
	}
	return points
}
