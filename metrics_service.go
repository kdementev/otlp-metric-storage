package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type dash0MetricsServiceServer struct {
	addr   string
	store  MetricsStore
	series *seriesCache

	instruments *instruments

	colmetricspb.UnimplementedMetricsServiceServer
}

func newServer(addr string, store MetricsStore, seriesCacheSize int) colmetricspb.MetricsServiceServer {
	return &dash0MetricsServiceServer{
		addr:        addr,
		store:       store,
		series:      newSeriesCache(seriesCacheSize),
		instruments: defaultInstruments,
	}
}

func (m *dash0MetricsServiceServer) Export(ctx context.Context, request *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	mapped := MapMetrics(request.GetResourceMetrics(), time.Now().UTC(), m.series)
	m.instruments.recordMapped(ctx, mapped)
	rejected, reasons := mapped.Rejected.Total(), mapped.Rejected.Message()
	slog.DebugContext(ctx, "Received export",
		slog.Int("gauge_points", len(mapped.Gauge)),
		slog.Int("sum_points", len(mapped.Sum)),
		slog.Int("series_to_write", len(mapped.Series)),
		slog.Int("series_cached", mapped.CachedSeries),
		slog.Int64("rejected_points", rejected),
		slog.String("rejected_reasons", reasons))

	if len(mapped.Gauge)+len(mapped.Sum) > 0 {
		if m.store == nil {
			m.series.resolve(mapped.Series, false)
			return nil, status.Error(codes.Unavailable, "metrics store is not configured")
		}
		if err := m.write(ctx, mapped); err != nil {
			attrs := []slog.Attr{
				slog.Any("error", err),
				slog.Int("gauge_points", len(mapped.Gauge)),
				slog.Int("sum_points", len(mapped.Sum)),
				slog.Int("series_to_write", len(mapped.Series)),
			}
			if id, ok := failedSeries(err); ok {
				attrs = append(attrs, slog.String("series_id", id.String()))
			}
			slog.LogAttrs(ctx, slog.LevelError, "Storing metrics failed", attrs...)
			return nil, storeErrorStatus(ctx, err)
		}
	}

	response := &colmetricspb.ExportMetricsServiceResponse{}
	if rejected > 0 {
		response.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: rejected,
			ErrorMessage:       reasons,
		}
	}
	return response, nil
}

// failedSeries returns the series that caused a write error. It reports false
// for batch failures and when both point inserts failed, since no single series
// explains those.
func failedSeries(err error) (SeriesID, bool) {
	if joined, ok := err.(interface{ Unwrap() []error }); ok && len(joined.Unwrap()) > 1 {
		return SeriesID{}, false
	}
	var row *rowError
	if !errors.As(err, &row) {
		return SeriesID{}, false
	}
	return row.seriesID, true
}

// storeErrorStatus hides database addresses and query details, which belong
// only in server logs.
func storeErrorStatus(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		return status.Error(codes.Canceled, "export canceled")
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "storing metrics timed out")
	default:
		// Let OTLP clients retry storage failures.
		return status.Error(codes.Unavailable, "storing metrics failed")
	}
}

// write stores series before points so a failed series insert leaves no orphaned points.
// Retrying a partial write can duplicate points outside the deduplication window.
func (m *dash0MetricsServiceServer) write(ctx context.Context, mapped MappedMetrics) error {
	if len(mapped.Series) > 0 {
		// A later point failure leaves confirmed series valid for the retry.
		start := time.Now()
		err := m.store.InsertSeries(ctx, mapped.Series)
		m.instruments.recordInsert(ctx, seriesTable, time.Since(start), err)
		m.series.resolve(mapped.Series, err == nil)
		if err != nil {
			return fmt.Errorf("series: %w", err)
		}
	}
	// Overlap independent flushes and let each finish even if another fails.
	var wg sync.WaitGroup
	var gaugeErr, sumErr error
	if len(mapped.Gauge) > 0 {
		wg.Go(func() {
			if err := m.insertPoints(ctx, gaugeTable, mapped.Gauge, m.store.InsertGauge); err != nil {
				gaugeErr = fmt.Errorf("gauge points: %w", err)
			}
		})
	}
	if len(mapped.Sum) > 0 {
		wg.Go(func() {
			if err := m.insertPoints(ctx, sumTable, mapped.Sum, m.store.InsertSum); err != nil {
				sumErr = fmt.Errorf("sum points: %w", err)
			}
		})
	}
	wg.Wait()
	return errors.Join(gaugeErr, sumErr)
}

// insertPoints records the duration and outcome of insert.
func (m *dash0MetricsServiceServer) insertPoints(ctx context.Context, table string, rows []NumberPointRow,
	insert func(context.Context, []NumberPointRow) error) error {
	start := time.Now()
	err := insert(ctx, rows)
	m.instruments.recordInsert(ctx, table, time.Since(start), err)
	if err == nil {
		m.instruments.pointsStored.Add(ctx, int64(len(rows)),
			metric.WithAttributes(attribute.String("db.collection.name", table)))
	}
	return err
}
