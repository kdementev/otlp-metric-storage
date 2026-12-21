package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type dash0MetricsServiceServer struct {
	addr   string
	store  MetricsStore
	series *seriesCache // series rows confirmed stored

	colmetricspb.UnimplementedMetricsServiceServer
}

func newServer(addr string, store MetricsStore) colmetricspb.MetricsServiceServer {
	return &dash0MetricsServiceServer{addr: addr, store: store, series: newSeriesCache(defaultSeriesCacheSize)}
}

func (m *dash0MetricsServiceServer) Export(ctx context.Context, request *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	slog.DebugContext(ctx, "Received ExportMetricsServiceRequest")
	metricsReceivedCounter.Add(ctx, 1)

	mapped := MapMetrics(request.GetResourceMetrics(), time.Now().UTC(), m.series)

	if len(mapped.Gauge)+len(mapped.Sum) > 0 {
		if m.store == nil {
			m.series.resolve(mapped.Series, false)
			return nil, status.Error(codes.Unavailable, "metrics store is not configured")
		}
		if err := m.write(ctx, mapped); err != nil {
			slog.ErrorContext(ctx, "Storing metrics failed", slog.Any("error", err))
			return nil, storeErrorStatus(ctx, err)
		}
	}

	response := &colmetricspb.ExportMetricsServiceResponse{}
	if rejected := mapped.Rejected.Total(); rejected > 0 {
		response.PartialSuccess = &colmetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: rejected,
			ErrorMessage:       mapped.Rejected.Message(),
		}
	}
	return response, nil
}

// storeErrorStatus maps a storage failure to a gRPC status. The message is
// fixed: the cause can contain addresses, schema details or query fragments,
// so it goes to the server log only.
func storeErrorStatus(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		return status.Error(codes.Canceled, "export canceled")
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "storing metrics timed out")
	default:
		// Treat other storage errors as retryable.
		return status.Error(codes.Unavailable, "storing metrics failed")
	}
}

// write stores series before points so a failed series insert leaves no orphaned points.
// Retrying a partial write can duplicate points outside the deduplication window.
func (m *dash0MetricsServiceServer) write(ctx context.Context, mapped MappedMetrics) error {
	if len(mapped.Series) > 0 {
		// A later point failure leaves confirmed series valid for the retry.
		err := m.store.InsertSeries(ctx, mapped.Series)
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
			if err := m.store.InsertGauge(ctx, mapped.Gauge); err != nil {
				gaugeErr = fmt.Errorf("gauge points: %w", err)
			}
		})
	}
	if len(mapped.Sum) > 0 {
		wg.Go(func() {
			if err := m.store.InsertSum(ctx, mapped.Sum); err != nil {
				sumErr = fmt.Errorf("sum points: %w", err)
			}
		})
	}
	wg.Wait()
	return errors.Join(gaugeErr, sumErr)
}
