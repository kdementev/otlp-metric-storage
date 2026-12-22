package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testInstruments returns instruments and a function that reads them. Keys are
// the metric name and its attributes. Histograms report their count.
func testInstruments(t *testing.T) (*instruments, func() map[string]int64) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	i, err := newInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	if err != nil {
		t.Fatalf("creating instruments: %v", err)
	}
	return i, func() map[string]int64 {
		t.Helper()
		var collected metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &collected); err != nil {
			t.Fatalf("collecting metrics: %v", err)
		}
		values := map[string]int64{}
		key := func(name string, attrs attribute.Set) string {
			return fmt.Sprintf("%s{%s}", name, attrs.Encoded(attribute.DefaultEncoder()))
		}
		for _, scope := range collected.ScopeMetrics {
			for _, m := range scope.Metrics {
				switch data := m.Data.(type) {
				case metricdata.Sum[int64]:
					for _, p := range data.DataPoints {
						values[key(m.Name, p.Attributes)] = p.Value
					}
				case metricdata.Histogram[float64]:
					for _, p := range data.DataPoints {
						values[key(m.Name, p.Attributes)] = int64(p.Count)
					}
				default:
					t.Errorf("unexpected data type %T for %s", data, m.Name)
				}
			}
		}
		return values
	}
}

func insertKey(table, errorType string) string {
	key := "db.client.operation.duration{db.collection.name=" + table + ",db.operation.name=INSERT,db.system.name=clickhouse"
	if errorType != "" {
		key += ",error.type=" + errorType
	}
	return key + "}"
}

func TestExportRecordsMetrics(t *testing.T) {
	const received = metricPrefix + "data_points.received{}"
	const lookups = metricPrefix + "series_cache.lookups"
	stored := func(table string) string {
		return metricPrefix + "data_points.stored{db.collection.name=" + table + "}"
	}
	gauge := gaugeMetric("g", numberPoint(exportTime, 1), numberPoint(exportTime, 2))
	sum := sumMetric("s", numberPoint(exportTime, 5))
	histogram := &metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{
		Histogram: &metricspb.Histogram{DataPoints: make([]*metricspb.HistogramDataPoint, 3)}}}

	tests := map[string]struct {
		store   *recordingStore
		exports [][]*metricspb.Metric
		want    map[string]int64
	}{
		"stored and rejected": {
			store:   &recordingStore{},
			exports: [][]*metricspb.Metric{{gauge, sum, histogram}},
			want: map[string]int64{
				received:           6,
				stored(gaugeTable): 2,
				stored(sumTable):   1,
				metricPrefix + "data_points.rejected{reason=histogram metrics are not supported yet}": 3,
				lookups + "{result=miss}":  2,
				insertKey(seriesTable, ""): 1,
				insertKey(gaugeTable, ""):  1,
				insertKey(sumTable, ""):    1,
			},
		},
		"cached series": {
			store:   &recordingStore{},
			exports: [][]*metricspb.Metric{{gauge}, {gauge}},
			want: map[string]int64{
				received:                   4,
				stored(gaugeTable):         4,
				lookups + "{result=miss}":  1,
				lookups + "{result=hit}":   1,
				insertKey(seriesTable, ""): 1,
				insertKey(gaugeTable, ""):  2,
			},
		},
		"one point table fails": {
			store:   &recordingStore{failOn: "sum", failErr: &clickhouse.Exception{Code: 241}},
			exports: [][]*metricspb.Metric{{gauge, sum}},
			want: map[string]int64{
				received:                   3,
				stored(gaugeTable):         2,
				lookups + "{result=miss}":  2,
				insertKey(seriesTable, ""): 1,
				insertKey(gaugeTable, ""):  1,
				insertKey(sumTable, "241"): 1,
			},
		},
		"series table fails": {
			store:   &recordingStore{failOn: "series"},
			exports: [][]*metricspb.Metric{{gauge}},
			want: map[string]int64{
				received:                         2,
				lookups + "{result=miss}":        1,
				insertKey(seriesTable, "_OTHER"): 1,
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			server := newServer("test", tt.store, 10).(*dash0MetricsServiceServer)
			instruments, read := testInstruments(t)
			server.instruments = instruments
			for _, metrics := range tt.exports {
				_, err := server.Export(t.Context(), exportRequest(metrics...))
				if (err != nil) != (tt.store.failOn != "") {
					t.Fatalf("Export: %v", err)
				}
			}
			if got := read(); !maps.Equal(got, tt.want) {
				t.Errorf("metrics:\n got %v\nwant %v", got, tt.want)
			}
		})
	}
}

// The client learns about a rejected point only from the successful retry, but
// each attempt counts it.
func TestExportCountsEveryAttempt(t *testing.T) {
	store := &recordingStore{failOn: "gauge"}
	server := newServer("test", store, 10).(*dash0MetricsServiceServer)
	instruments, read := testInstruments(t)
	server.instruments = instruments
	request := exportRequest(gaugeMetric("g", numberPoint(exportTime, 1), numberPoint(time.Unix(0, 0), 2)))

	response, err := server.Export(t.Context(), request)
	if status.Code(err) != codes.Unavailable || response != nil {
		t.Fatalf("first attempt = %v, %v; want no response and code Unavailable", response, err)
	}
	store.failOn = ""
	response, err = server.Export(t.Context(), request)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got := response.GetPartialSuccess().GetRejectedDataPoints(); got != 1 {
		t.Errorf("retry rejected %d points, want 1", got)
	}

	want := map[string]int64{
		metricPrefix + "data_points.received{}":                                    4,
		metricPrefix + "data_points.rejected{reason=data point without timestamp}": 2,
		metricPrefix + "data_points.stored{db.collection.name=" + gaugeTable + "}": 1,
		metricPrefix + "series_cache.lookups{result=miss}":                         1,
		metricPrefix + "series_cache.lookups{result=hit}":                          1,
		insertKey(seriesTable, ""):                                                 1,
		insertKey(gaugeTable, "_OTHER"):                                            1,
		insertKey(gaugeTable, ""):                                                  1,
	}
	if got := read(); !maps.Equal(got, want) {
		t.Errorf("metrics:\n got %v\nwant %v", got, want)
	}
}

// failingPointsStore returns a fixed result for each point table.
type failingPointsStore struct {
	recordingStore
	gaugeErr, sumErr error
}

func (s *failingPointsStore) InsertGauge(context.Context, []NumberPointRow) error { return s.gaugeErr }
func (s *failingPointsStore) InsertSum(context.Context, []NumberPointRow) error   { return s.sumErr }

func TestExportFailureLogsSeriesID(t *testing.T) {
	gaugeRow := fmt.Errorf("appending row: %w", &rowError{seriesID: SeriesID{0xAB, 0xCD, 15: 0x01}, err: errors.New("bad gauge")})
	sumRow := fmt.Errorf("appending row: %w", &rowError{seriesID: SeriesID{0xEF, 15: 0x02}, err: errors.New("bad sum")})
	batch := errors.New("sending batch")
	tests := map[string]struct {
		gaugeErr, sumErr error
		want             any
	}{
		"gauge row":               {gaugeRow, nil, "abcd0000000000000000000000000001"},
		"sum row":                 {nil, sumRow, "ef000000000000000000000000000002"},
		"gauge batch":             {batch, nil, nil},
		"gauge row and sum row":   {gaugeRow, sumRow, nil},
		"gauge row and sum batch": {gaugeRow, batch, nil},
		"gauge batch and sum row": {batch, sumRow, nil},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
			defer slog.SetDefault(previous)

			store := &failingPointsStore{gaugeErr: tt.gaugeErr, sumErr: tt.sumErr}
			if _, err := newServer("test", store, 10).Export(t.Context(), exportRequest(
				gaugeMetric("g", numberPoint(exportTime, 1)), sumMetric("s", numberPoint(exportTime, 1)))); err == nil {
				t.Fatal("Export succeeded")
			}
			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatalf("parsing log output %q: %v", output.String(), err)
			}
			if record["msg"] != "Storing metrics failed" || record["series_id"] != tt.want {
				t.Errorf("log record = %v, want series_id %v", record, tt.want)
			}
			logged := fmt.Sprint(record["error"])
			for _, cause := range []error{tt.gaugeErr, tt.sumErr} {
				if cause != nil && !strings.Contains(logged, cause.Error()) {
					t.Errorf("logged error %q does not contain %q", logged, cause)
				}
			}
		})
	}
}

func TestLimitConcurrencyCountsRefusedExports(t *testing.T) {
	instruments, read := testInstruments(t)
	limit := limitConcurrency(1, instruments)
	_, err := limit(t.Context(), nil, exportInfo, func(ctx context.Context, _ any) (any, error) {
		_, refused := limit(ctx, nil, exportInfo, func(context.Context, any) (any, error) { return nil, nil })
		if refused == nil {
			t.Error("second call was not refused")
		}
		return nil, nil
	})
	if err != nil {
		t.Errorf("first call: %v", err)
	}
	want := map[string]int64{metricPrefix + "exports.refused{}": 1}
	if got := read(); !maps.Equal(got, want) {
		t.Errorf("metrics = %v, want %v", got, want)
	}
}

func TestErrorType(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := map[string]struct {
		ctx  context.Context
		err  error
		want string
	}{
		"canceled":          {context.Background(), fmt.Errorf("insert: %w", context.Canceled), "canceled"},
		"connection closed": {canceled, errors.New("use of closed connection"), "canceled"},
		"deadline":          {context.Background(), context.DeadlineExceeded, "deadline_exceeded"},
		"clickhouse":        {context.Background(), fmt.Errorf("insert: %w", &clickhouse.Exception{Code: 60}), "60"},
		"anything else":     {context.Background(), errors.New("dial tcp 10.0.0.1:9000: refused"), "_OTHER"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := errorType(tt.ctx, tt.err); got != tt.want {
				t.Errorf("errorType = %q, want %q", got, tt.want)
			}
		})
	}
}
