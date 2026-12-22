package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recordingStore records all insert attempts but keeps only successful rows.
type recordingStore struct {
	mu      sync.Mutex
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

func (s *recordingStore) InsertSeries(_ context.Context, rows []SeriesRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.record("series"); err != nil {
		return err
	}
	s.series = append(s.series, rows...)
	return nil
}

func (s *recordingStore) InsertGauge(_ context.Context, rows []NumberPointRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.record("gauge"); err != nil {
		return err
	}
	s.gauge = append(s.gauge, rows...)
	return nil
}

func (s *recordingStore) InsertSum(_ context.Context, rows []NumberPointRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.record("sum"); err != nil {
		return err
	}
	s.sum = append(s.sum, rows...)
	return nil
}

// rendezvousStore blocks each point insert until the other starts.
type rendezvousStore struct {
	recordingStore
	gaugeStarted, sumStarted chan struct{}
}

func meet(ctx context.Context, mine, other chan struct{}) error {
	close(mine)
	select {
	case <-other:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *rendezvousStore) InsertGauge(ctx context.Context, rows []NumberPointRow) error {
	if err := meet(ctx, s.gaugeStarted, s.sumStarted); err != nil {
		return err
	}
	return s.recordingStore.InsertGauge(ctx, rows)
}

func (s *rendezvousStore) InsertSum(ctx context.Context, rows []NumberPointRow) error {
	if err := meet(ctx, s.sumStarted, s.gaugeStarted); err != nil {
		return err
	}
	return s.recordingStore.InsertSum(ctx, rows)
}

// slowPointsStore delays point inserts that succeed, so one that fails returns
// first. Like a database call, a delayed insert stops if its context ends.
type slowPointsStore struct{ recordingStore }

func (s *slowPointsStore) delay(ctx context.Context, call string) error {
	if call == s.failOn {
		return nil
	}
	select {
	case <-time.After(time.Second):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowPointsStore) InsertGauge(ctx context.Context, rows []NumberPointRow) error {
	if err := s.delay(ctx, "gauge"); err != nil {
		return err
	}
	return s.recordingStore.InsertGauge(ctx, rows)
}

func (s *slowPointsStore) InsertSum(ctx context.Context, rows []NumberPointRow) error {
	if err := s.delay(ctx, "sum"); err != nil {
		return err
	}
	return s.recordingStore.InsertSum(ctx, rows)
}

func exportRequest(metrics ...*metricspb.Metric) *colmetricspb.ExportMetricsServiceRequest {
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: testResourceMetrics(metrics...)}
}

var exportTime = time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)

func TestExportStoresSeriesBeforePoints(t *testing.T) {
	store := &recordingStore{}
	out, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(
		gaugeMetric("g", numberPoint(exportTime, 1)),
		sumMetric("s", numberPoint(exportTime, 2)),
	))
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	if out.GetPartialSuccess() != nil {
		t.Errorf("unexpected partial success: %v", out.GetPartialSuccess())
	}
	if len(store.calls) != 3 || store.calls[0] != "series" ||
		!slices.Contains(store.calls, "gauge") || !slices.Contains(store.calls, "sum") {
		t.Errorf("insert calls = %v, want series first, then gauge and sum", store.calls)
	}
	if len(store.series) != 2 || len(store.gauge) != 1 || len(store.sum) != 1 {
		t.Errorf("stored %d series, %d gauge, %d sum rows; want 2, 1, 1", len(store.series), len(store.gauge), len(store.sum))
	}
}

func TestExportWritesPointTablesConcurrently(t *testing.T) {
	store := &rendezvousStore{gaugeStarted: make(chan struct{}), sumStarted: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := newServer(store, defaultSeriesCacheSize).Export(ctx, exportRequest(
		gaugeMetric("g", numberPoint(exportTime, 1)),
		sumMetric("s", numberPoint(exportTime, 2)),
	))
	if err != nil {
		t.Fatalf("Export: %v (point inserts did not overlap)", err)
	}
}

func TestExportFailedPointTableDoesNotStopOthers(t *testing.T) {
	for failing, want := range map[string]struct{ gauge, sum int }{
		"gauge": {gauge: 0, sum: 1},
		"sum":   {gauge: 1, sum: 0},
	} {
		t.Run(failing+" fails", func(t *testing.T) {
			// Fake time ends the delay only once the failure has been handled.
			synctest.Test(t, func(t *testing.T) {
				store := &slowPointsStore{recordingStore{failOn: failing}}
				_, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(
					gaugeMetric("g", numberPoint(exportTime, 1)),
					sumMetric("s", numberPoint(exportTime, 2)),
				))
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("Export error = %v, want code Unavailable so clients retry", err)
				}
				if len(store.gauge) != want.gauge || len(store.sum) != want.sum {
					t.Errorf("stored %d gauge and %d sum points, want %d and %d: one failure must not stop the other insert",
						len(store.gauge), len(store.sum), want.gauge, want.sum)
				}
			})
		})
	}
}

func TestExportWritesOnlyNonEmptyTables(t *testing.T) {
	store := &recordingStore{}
	if _, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1)))); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if want := []string{"series", "gauge"}; !slices.Equal(store.calls, want) {
		t.Errorf("insert calls = %v, want %v", store.calls, want)
	}
}

func TestExportWritesKnownSeriesOnce(t *testing.T) {
	store := &recordingStore{}
	server := newServer(store, defaultSeriesCacheSize)
	for i := range 3 {
		if _, err := server.Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime.Add(time.Duration(i)*time.Minute), 1)))); err != nil {
			t.Fatalf("Export %d: %v", i, err)
		}
	}
	if want := []string{"series", "gauge", "gauge", "gauge"}; !slices.Equal(store.calls, want) {
		t.Errorf("insert calls = %v, want %v: the series row only with the first export", store.calls, want)
	}
}

func TestExportCachesSeriesOnlyAfterTheyAreStored(t *testing.T) {
	request := exportRequest(gaugeMetric("g", numberPoint(exportTime, 1)))

	t.Run("series insert fails", func(t *testing.T) {
		store := &recordingStore{failOn: "series"}
		server := newServer(store, defaultSeriesCacheSize)
		if _, err := server.Export(t.Context(), request); err == nil {
			t.Fatal("first export: want an error")
		}
		store.failOn = ""
		if _, err := server.Export(t.Context(), request); err != nil {
			t.Fatalf("retry: %v", err)
		}
		if len(store.series) != 1 {
			t.Errorf("stored %d series rows, want the retry to write the row the failed insert did not", len(store.series))
		}
	})

	t.Run("point insert fails", func(t *testing.T) {
		store := &recordingStore{failOn: "gauge"}
		server := newServer(store, defaultSeriesCacheSize)
		if _, err := server.Export(t.Context(), request); err == nil {
			t.Fatal("first export: want an error")
		}
		store.failOn = ""
		if _, err := server.Export(t.Context(), request); err != nil {
			t.Fatalf("retry: %v", err)
		}
		if want := []string{"series", "gauge", "gauge"}; !slices.Equal(store.calls, want) {
			t.Errorf("insert calls = %v, want %v", store.calls, want)
		}
	})
}

// An unresolved write forces every future lookup for that series to miss.
func TestExportResolvesAllPendingSeries(t *testing.T) {
	request := exportRequest(gaugeMetric("g", numberPoint(exportTime, 1)), sumMetric("s", numberPoint(exportTime, 2)))
	for name, store := range map[string]MetricsStore{
		"stored":              &recordingStore{},
		"series insert fails": &recordingStore{failOn: "series"},
		"point insert fails":  &recordingStore{failOn: "sum"},
		"no store":            nil,
	} {
		t.Run(name, func(t *testing.T) {
			server := newServer(store, defaultSeriesCacheSize).(*dash0MetricsServiceServer)
			_, _ = server.Export(t.Context(), request)
			if n := len(server.series.pending); n != 0 {
				t.Errorf("%d series still pending after Export returned", n)
			}
		})
	}
}

func TestExportFailedSeriesInsertStoresNoPoints(t *testing.T) {
	store := &recordingStore{failOn: "series"}
	_, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))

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
	_, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Export error = %v, want code Unavailable so clients retry", err)
	}
	if msg := status.Convert(err).Message(); strings.Contains(msg, "clickhouse-0.internal") || msg != "storing metrics failed" {
		t.Errorf("client message = %q, want the fixed message without internal details", msg)
	}
}

// Either the context or the store error alone must decide the status: the driver
// can report an ended context as a connection error.
func TestExportCanceledOrTimedOut(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancelExpired()
	closed := errors.New("use of closed connection")

	tests := map[string]struct {
		ctx  context.Context
		err  error
		want codes.Code
	}{
		"canceled context": {canceled, closed, codes.Canceled},
		"canceled error":   {t.Context(), fmt.Errorf("sending batch: %w", context.Canceled), codes.Canceled},
		"expired context":  {expired, closed, codes.DeadlineExceeded},
		"deadline error":   {t.Context(), fmt.Errorf("sending batch: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			store := &recordingStore{failOn: "series", failErr: tt.err}
			_, err := newServer(store, defaultSeriesCacheSize).Export(tt.ctx, exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))
			if status.Code(err) != tt.want {
				t.Fatalf("Export error = %v, want code %v", err, tt.want)
			}
		})
	}
}

func TestExportReportsRejectedPoints(t *testing.T) {
	store := &recordingStore{}
	out, err := newServer(store, defaultSeriesCacheSize).Export(t.Context(), exportRequest(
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
	server := newServer(nil, defaultSeriesCacheSize)

	if _, err := server.Export(t.Context(), exportRequest()); err != nil {
		t.Errorf("request without data points: %v", err)
	}
	_, err := server.Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("request with data points: error = %v, want code Unavailable", err)
	}
}
