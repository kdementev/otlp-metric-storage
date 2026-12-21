package main

import (
	"fmt"
	"testing"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestExportRefusesUnpersistedDataPoints covers the interim guard: until the
// series mapper is wired in, Export must refuse data points rather than
// acknowledge data it does not store.
func TestExportRefusesUnpersistedDataPoints(t *testing.T) {
	tests := []struct {
		name        string
		metrics     []*metricspb.Metric
		wantRefused int
	}{
		{name: "no data points"},
		{
			name: "gauges and sums",
			metrics: []*metricspb.Metric{
				{Name: "test.gauge", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
					DataPoints: []*metricspb.NumberDataPoint{{}, {}, {}},
				}}},
				{Name: "test.sum", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
					DataPoints: []*metricspb.NumberDataPoint{{}, {}},
				}}},
			},
			wantRefused: 5,
		},
		{
			name: "histograms and summaries",
			metrics: []*metricspb.Metric{
				{Name: "test.histogram", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
					DataPoints: []*metricspb.HistogramDataPoint{{}, {}},
				}}},
				{Name: "test.exponential", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
					DataPoints: []*metricspb.ExponentialHistogramDataPoint{{}},
				}}},
				{Name: "test.summary", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
					DataPoints: []*metricspb.SummaryDataPoint{{}},
				}}},
			},
			wantRefused: 4,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &colmetricspb.ExportMetricsServiceRequest{
				ResourceMetrics: []*metricspb.ResourceMetrics{{
					ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: tt.metrics}},
				}},
			}
			out, err := newServer("test", nil).Export(t.Context(), req)

			if tt.wantRefused == 0 {
				if err != nil {
					t.Fatalf("Export: %v", err)
				}
				if partial := out.GetPartialSuccess(); partial.GetRejectedDataPoints() != 0 || partial.GetErrorMessage() != "" {
					t.Errorf("unexpected partial success: %v", partial)
				}
				return
			}
			if status.Code(err) != codes.Unimplemented {
				t.Fatalf("Export error = %v, want code Unimplemented", err)
			}
			want := fmt.Sprintf("persisting metrics is not implemented yet; %d data points not stored", tt.wantRefused)
			if got := status.Convert(err).Message(); got != want {
				t.Errorf("Export message = %q, want %q", got, want)
			}
		})
	}
}
