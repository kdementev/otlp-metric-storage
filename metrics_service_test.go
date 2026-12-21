package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recordingStore records inserts in call order and can fail one of them.
// Rows are kept only for inserts that succeed, i.e. what would be persisted.
type recordingStore struct {
	calls   []string
	series  []SeriesRow
	gauge   []NumberPointRow
	sum     []NumberPointRow
	failOn  string
	failErr error // returned by the failing insert; defaults to a generic error
}

func (s *recordingStore) record(call string) error {
	s.calls = append(s.calls, call)
	if call != s.failOn {
		return nil
	}
	if s.failErr != nil {
		return s.failErr
	}
	return errors.New("insert failed")
}

func (s *recordingStore) CreateTables(context.Context) error { return nil }
func (s *recordingStore) Close() error                       { return nil }

func (s *recordingStore) InsertSeries(_ context.Context, rows []SeriesRow) error {
	if err := s.record("series"); err != nil {
		return err
	}
	s.series = append(s.series, rows...)
	return nil
}

func (s *recordingStore) InsertGauge(_ context.Context, rows []NumberPointRow) error {
	if err := s.record("gauge"); err != nil {
		return err
	}
	s.gauge = append(s.gauge, rows...)
	return nil
}

func (s *recordingStore) InsertSum(_ context.Context, rows []NumberPointRow) error {
	if err := s.record("sum"); err != nil {
		return err
	}
	s.sum = append(s.sum, rows...)
	return nil
}

func exportRequest(metrics ...*metricspb.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: testResourceMetrics(metrics...)}
}

var exportTime = time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

func TestExportStoresSeriesBeforePoints(t *testing.T) {
	store := &recordingStore{}
	out, err := newServer("test", store).Export(t.Context(), exportRequest(
		gaugeMetric("g", numberPoint(exportTime, 1)),
		sumMetric("s", numberPoint(exportTime, 2)),
	))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if out.GetPartialSuccess() != nil {
		t.Errorf("unexpected partial success: %v", out.GetPartialSuccess())
	}
	if want := []string{"series", "gauge", "sum"}; !slices.Equal(store.calls, want) {
		t.Errorf("insert order = %v, want %v", store.calls, want)
	}
	if len(store.series) != 2 || len(store.gauge) != 1 || len(store.sum) != 1 {
		t.Errorf("stored %d series, %d gauge, %d sum rows; want 2, 1, 1", len(store.series), len(store.gauge), len(store.sum))
	}
}

func TestExportFailedSeriesInsertStoresNoPoints(t *testing.T) {
	store := &recordingStore{failOn: "series"}
	_, err := newServer("test", store).Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Export error = %v, want code Unavailable so clients retry", err)
	}
	if want := []string{"series"}; !slices.Equal(store.calls, want) {
		t.Errorf("insert calls = %v, want %v: no points without their series", store.calls, want)
	}
}

func TestExportStoreErrorHidesDetails(t *testing.T) {
	const internal = "dial tcp clickhouse-0.internal:9000: connection refused"
	store := &recordingStore{failOn: "gauge", failErr: errors.New(internal)}
	_, err := newServer("test", store).Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Export error = %v, want code Unavailable so clients retry", err)
	}
	if msg := status.Convert(err).Message(); strings.Contains(msg, "clickhouse-0.internal") || msg != "storing metrics failed" {
		t.Errorf("client message = %q, want the fixed message without internal details", msg)
	}
}

func TestExportCanceledByClient(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	store := &recordingStore{failOn: "series", failErr: fmt.Errorf("sending batch: %w", context.Canceled)}
	_, err := newServer("test", store).Export(ctx, exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("Export error = %v, want code Canceled", err)
	}
}

func TestExportReportsRejectedPoints(t *testing.T) {
	store := &recordingStore{}
	out, err := newServer("test", store).Export(t.Context(), exportRequest(
		gaugeMetric("g", numberPoint(exportTime, 1)),
		&metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{}, {}},
		}}},
	))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	partial := out.GetPartialSuccess()
	if partial.GetRejectedDataPoints() != 2 || partial.GetErrorMessage() != "histogram metrics are not supported yet (2 data points)" {
		t.Errorf("partial success = %v, want 2 rejected histogram points", partial)
	}
	if len(store.gauge) != 1 {
		t.Errorf("stored %d gauge points, want the supported point stored", len(store.gauge))
	}
}

func TestExportWithoutStore(t *testing.T) {
	server := newServer("test", nil)

	if _, err := server.Export(t.Context(), exportRequest()); err != nil {
		t.Errorf("request without data points: %v", err)
	}
	_, err := server.Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("request with data points: error = %v, want code Unavailable", err)
	}
}
