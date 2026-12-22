package main

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const metricPrefix = "com.dash0.homeexercise."

// instruments are the service's own metrics. The gRPC instrumentation already
// reports call counts, durations and status codes.
type instruments struct {
	pointsReceived metric.Int64Counter
	pointsStored   metric.Int64Counter
	pointsRejected metric.Int64Counter
	seriesLookups  metric.Int64Counter
	exportsRefused metric.Int64Counter
	insertDuration metric.Float64Histogram
}

// defaultInstruments starts reporting once setupOTelSDK sets the meter provider.
var defaultInstruments = func() *instruments {
	i, err := newInstruments(otel.Meter(name))
	if err != nil {
		panic(err)
	}
	return i
}()

func newInstruments(meter metric.Meter) (*instruments, error) {
	var errs []error
	counter := func(name, unit, description string) metric.Int64Counter {
		c, err := meter.Int64Counter(metricPrefix+name, metric.WithUnit(unit), metric.WithDescription(description))
		errs = append(errs, err)
		return c
	}
	i := &instruments{
		pointsReceived: counter("data_points.received", "{data_point}",
			"Data points in processed exports, including retries"),
		pointsStored: counter("data_points.stored", "{data_point}",
			"Data points in inserts confirmed by ClickHouse, including deduplicated retries"),
		pointsRejected: counter("data_points.rejected", "{data_point}",
			"Data points found invalid or unsupported, by reason, including retries and failed exports"),
		seriesLookups: counter("series_cache.lookups", "{lookup}",
			"Series cache lookups by result; a miss attempts a metadata write"),
		exportsRefused: counter("exports.refused", "{export}",
			"Exports refused by the concurrency limit"),
	}
	var err error
	// Name, unit, buckets and attributes follow the OpenTelemetry database conventions.
	i.insertDuration, err = meter.Float64Histogram("db.client.operation.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of ClickHouse inserts, including the wait for the flush"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10))
	errs = append(errs, err)
	return i, errors.Join(errs...)
}

func (i *instruments) recordMapped(ctx context.Context, mapped MappedMetrics) {
	i.pointsReceived.Add(ctx, int64(len(mapped.Gauge)+len(mapped.Sum))+mapped.Rejected.Total())
	for reason, n := range mapped.Rejected {
		i.pointsRejected.Add(ctx, n, metric.WithAttributes(attribute.String("reason", reason)))
	}
	if mapped.CachedSeries > 0 {
		i.seriesLookups.Add(ctx, int64(mapped.CachedSeries), metric.WithAttributes(attribute.String("result", "hit")))
	}
	if len(mapped.Series) > 0 {
		i.seriesLookups.Add(ctx, int64(len(mapped.Series)), metric.WithAttributes(attribute.String("result", "miss")))
	}
}

func (i *instruments) recordInsert(ctx context.Context, table string, duration time.Duration, err error) {
	attrs := []attribute.KeyValue{
		attribute.String("db.system.name", "clickhouse"),
		attribute.String("db.operation.name", "INSERT"),
		attribute.String("db.collection.name", table),
	}
	if err != nil {
		attrs = append(attrs, attribute.String("error.type", errorType(ctx, err)))
	}
	i.insertDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(attrs...))
}

// errorType returns a ClickHouse error code or another value from a small set,
// since error messages would create a new time series each.
func errorType(ctx context.Context, err error) string {
	var exception *clickhouse.Exception
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.As(err, &exception):
		return strconv.Itoa(int(exception.Code))
	default:
		return "_OTHER"
	}
}
