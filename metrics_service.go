package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type dash0MetricsServiceServer struct {
	addr  string
	store MetricsStore

	colmetricspb.UnimplementedMetricsServiceServer
}

func newServer(addr string, store MetricsStore) colmetricspb.MetricsServiceServer {
	return &dash0MetricsServiceServer{addr: addr, store: store}
}

func (m *dash0MetricsServiceServer) Export(ctx context.Context, request *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	slog.DebugContext(ctx, "Received ExportMetricsServiceRequest")
	metricsReceivedCounter.Add(ctx, 1)

	mapped := MapMetrics(request.GetResourceMetrics(), time.Now().UTC())

	if len(mapped.Gauge)+len(mapped.Sum) > 0 {
		if m.store == nil {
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
	if err := m.store.InsertSeries(ctx, mapped.Series); err != nil {
		return fmt.Errorf("series: %w", err)
	}
	if err := m.store.InsertGauge(ctx, mapped.Gauge); err != nil {
		return fmt.Errorf("gauge points: %w", err)
	}
	if err := m.store.InsertSum(ctx, mapped.Sum); err != nil {
		return fmt.Errorf("sum points: %w", err)
	}
	return nil
}
