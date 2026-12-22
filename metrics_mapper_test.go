package main

import (
	"math"
	"reflect"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

var testUpdatedAt = time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

func unixNanos(t time.Time) uint64 { return uint64(t.UnixNano()) }

func numberPoint(t time.Time, value float64, attrs ...*commonpb.KeyValue) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: unixNanos(t.Add(-time.Minute)),
		TimeUnixNano:      unixNanos(t),
		Value:             &metricspb.NumberDataPoint_AsDouble{AsDouble: value},
	}
}

func gaugeMetric(name string, points ...*metricspb.NumberDataPoint) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Unit: "1", Description: "a gauge",
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}}
}

func sumMetric(name string, points ...*metricspb.NumberDataPoint) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Unit: "{request}", Description: "a sum",
		Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			IsMonotonic:            true,
			DataPoints:             points,
		}}}
}

func testResourceMetrics(metrics ...*metricspb.Metric) []*metricspb.ResourceMetrics {
	return []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strValue("checkout")),
			kv("host.name", strValue("host-1")),
		}},
		SchemaUrl: "https://opentelemetry.io/schemas/1.27.0",
		ScopeMetrics: []*metricspb.ScopeMetrics{{
			Scope: &commonpb.InstrumentationScope{
				Name: "io.opentelemetry.http", Version: "1.2.3",
				Attributes:             []*commonpb.KeyValue{kv("scope.key", strValue("scope.value"))},
				DroppedAttributesCount: 1,
			},
			SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
			Metrics:   metrics,
		}},
	}}
}

// seriesFor returns the series row a point resolves to: same ID, on the UTC
// day of the point's timestamp.
func seriesFor(t *testing.T, mapped MappedMetrics, p NumberPointRow) SeriesRow {
	t.Helper()
	for _, s := range mapped.Series {
		if s.SeriesID == p.SeriesID && s.Day.Equal(UTCDay(p.TimeUnix)) {
			return s
		}
	}
	t.Fatalf("no series row for point %s at %v", p.SeriesID, p.TimeUnix)
	return SeriesRow{}
}

func TestMapMetricsMixedRequest(t *testing.T) {
	beforeMidnight := time.Date(2026, 1, 1, 23, 59, 30, 0, time.UTC)
	afterMidnight := beforeMidnight.Add(time.Minute)

	mapped := MapMetrics(testResourceMetrics(
		gaugeMetric("system.cpu.utilization",
			numberPoint(beforeMidnight, 0.5, kv("cpu", intValue(0))),
			numberPoint(afterMidnight, 0.6, kv("cpu", intValue(0))),
		),
		sumMetric("http.server.request.count",
			numberPoint(afterMidnight, 10, kv("method", strValue("GET"))),
			numberPoint(afterMidnight, 3, kv("method", strValue("POST"))),
		),
		&metricspb.Metric{Name: "latency", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{}, {}, {}},
		}}},
	), testUpdatedAt, nil)

	if len(mapped.Gauge) != 2 || len(mapped.Sum) != 2 {
		t.Fatalf("got %d gauge and %d sum points, want 2 and 2", len(mapped.Gauge), len(mapped.Sum))
	}
	// The gauge series crosses midnight: one series, a row for each day.
	if len(mapped.Series) != 4 {
		t.Fatalf("got %d series rows, want 4 (gauge on 2 days, 2 sum series)", len(mapped.Series))
	}
	if a, b := mapped.Gauge[0].SeriesID, mapped.Gauge[1].SeriesID; a != b {
		t.Errorf("gauge points of one series have different IDs %s and %s", a, b)
	}
	if a, b := mapped.Sum[0].SeriesID, mapped.Sum[1].SeriesID; a == b {
		t.Errorf("sum points with different attributes share ID %s", a)
	}

	for _, p := range mapped.Gauge {
		s := seriesFor(t, mapped, p)
		if s.MetricType != MetricTypeGauge || s.MetricName != "system.cpu.utilization" {
			t.Errorf("gauge point resolves to series %q of type %d", s.MetricName, s.MetricType)
		}
		if s.IsMonotonic || s.AggregationTemporality != AggregationTemporalityUnspecified {
			t.Errorf("gauge series has IsMonotonic = %t, AggregationTemporality = %d; want false and unspecified",
				s.IsMonotonic, s.AggregationTemporality)
		}
	}
	sum := seriesFor(t, mapped, mapped.Sum[0])
	want := SeriesRow{
		Day:                    time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		SeriesID:               mapped.Sum[0].SeriesID,
		MetricName:             "http.server.request.count",
		ServiceName:            "checkout",
		MetricType:             MetricTypeSum,
		MetricUnit:             "{request}",
		AggregationTemporality: AggregationTemporalityCumulative,
		IsMonotonic:            true,
		ResourceAttributes:     map[string]string{"service.name": "checkout", "host.name": "host-1"},
		ScopeName:              "io.opentelemetry.http",
		ScopeVersion:           "1.2.3",
		ScopeAttributes:        map[string]string{"scope.key": "scope.value"},
		Attributes:             map[string]string{"method": "GET"},
		MetricDescription:      "a sum",
		ResourceSchemaURL:      "https://opentelemetry.io/schemas/1.27.0",
		ScopeSchemaURL:         "https://opentelemetry.io/schemas/1.26.0",
		ScopeDroppedAttrCount:  1,
		UpdatedAt:              testUpdatedAt,
	}
	if !reflect.DeepEqual(sum, want) {
		t.Errorf("sum series row:\n got %+v\nwant %+v", sum, want)
	}

	wantPoint := NumberPointRow{
		SeriesID:      mapped.Sum[0].SeriesID,
		StartTimeUnix: afterMidnight.Add(-time.Minute),
		TimeUnix:      afterMidnight,
		Value:         10,
	}
	if !reflect.DeepEqual(mapped.Sum[0], wantPoint) {
		t.Errorf("sum point:\n got %+v\nwant %+v", mapped.Sum[0], wantPoint)
	}

	if got := mapped.Rejected.Total(); got != 3 {
		t.Errorf("rejected %d data points, want 3 histogram points", got)
	}
}

func TestMapMetricsDeduplicatesSeriesWithinRequest(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	// The same series twice in one request, in separate ResourceMetrics.
	rms := append(
		testResourceMetrics(gaugeMetric("g", numberPoint(ts, 1))),
		testResourceMetrics(gaugeMetric("g", numberPoint(ts.Add(time.Minute), 2)))...,
	)
	mapped := MapMetrics(rms, testUpdatedAt, nil)
	if len(mapped.Series) != 1 || len(mapped.Gauge) != 2 {
		t.Fatalf("got %d series rows and %d points, want 1 and 2", len(mapped.Series), len(mapped.Gauge))
	}
}

func TestMapMetricsSkipsStoredSeries(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	request := func(ts time.Time, description string) []*metricspb.ResourceMetrics {
		rms := testResourceMetrics(gaugeMetric("g", numberPoint(ts, 1)))
		rms[0].ScopeMetrics[0].Metrics[0].Description = description
		return rms
	}
	// Isolate pending writes so one case cannot affect another.
	storedCache := func() *seriesCache {
		c := newSeriesCache(defaultSeriesCacheSize)
		c.resolve(MapMetrics(request(ts, "d"), testUpdatedAt, c).Series, true)
		return c
	}

	tests := map[string]struct {
		cache      *seriesCache
		request    []*metricspb.ResourceMetrics
		wantSeries int
	}{
		"stored series":       {storedCache(), request(ts.Add(time.Hour), "d"), 0},
		"changed description": {storedCache(), request(ts.Add(time.Hour), "d2"), 1},
		"next UTC day":        {storedCache(), request(ts.AddDate(0, 0, 1), "d"), 1},
		"stored and next day": {storedCache(), append(request(ts, "d"), request(ts.AddDate(0, 0, 1), "d")...), 1},
		"no cache":            {nil, request(ts, "d"), 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			mapped := MapMetrics(tt.request, testUpdatedAt, tt.cache)
			if len(mapped.Series) != tt.wantSeries {
				t.Errorf("got %d series rows, want %d", len(mapped.Series), tt.wantSeries)
			}
			if len(mapped.Gauge) != len(tt.request) {
				t.Errorf("got %d points, want %d", len(mapped.Gauge), len(tt.request))
			}
		})
	}
}

func TestMapMetricsIdentityIgnoresDescriptiveFields(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	base := testResourceMetrics(gaugeMetric("g", numberPoint(ts, 1, kv("k", strValue("v")))))

	changed := testResourceMetrics(gaugeMetric("g", numberPoint(ts.AddDate(0, 0, 3), 99, kv("k", strValue("v")))))
	changed[0].SchemaUrl = "https://opentelemetry.io/schemas/1.30.0"
	sm := changed[0].ScopeMetrics[0]
	sm.SchemaUrl = "https://opentelemetry.io/schemas/1.30.0"
	sm.Scope.DroppedAttributesCount = 7
	sm.Metrics[0].Description = "new description"
	dp := sm.Metrics[0].GetGauge().DataPoints[0]
	dp.StartTimeUnixNano = 1
	dp.Flags = 1

	a := MapMetrics(base, testUpdatedAt, nil).Gauge[0].SeriesID
	b := MapMetrics(changed, testUpdatedAt.Add(time.Hour), nil).Gauge[0].SeriesID
	if a != b {
		t.Fatalf("descriptive fields, timestamps or values changed the SeriesID: %s != %s", a, b)
	}
}

func TestMapMetricsRejectsUnsupportedData(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	badSum := sumMetric("s", numberPoint(ts, 1), numberPoint(ts, 2))
	badSum.GetSum().AggregationTemporality = 7

	mapped := MapMetrics(testResourceMetrics(
		badSum,
		&metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{}},
		}}},
		&metricspb.Metric{Name: "e", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
			DataPoints: []*metricspb.ExponentialHistogramDataPoint{{}},
		}}},
		&metricspb.Metric{Name: "q", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
			DataPoints: []*metricspb.SummaryDataPoint{{}},
		}}},
		&metricspb.Metric{Name: "no data"},
	), testUpdatedAt, nil)

	if len(mapped.Series)+len(mapped.Gauge)+len(mapped.Sum) != 0 {
		t.Fatalf("stored rows for unsupported data: %+v", mapped)
	}
	if got := mapped.Rejected.Total(); got != 5 {
		t.Errorf("rejected %d data points, want 5", got)
	}
	const wantMessage = "exponential histogram metrics are not supported yet (1 data points); " +
		"histogram metrics are not supported yet (1 data points); " +
		"sum without delta or cumulative aggregation temporality (2 data points); " +
		"summary metrics are not supported yet (1 data points)"
	if got := mapped.Rejected.Message(); got != wantMessage {
		t.Errorf("message:\n got %q\nwant %q", got, wantMessage)
	}
}

func TestMapMetricsSumTemporality(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	tests := map[string]struct {
		temporality metricspb.AggregationTemporality
		wantStored  bool
	}{
		"unspecified": {metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_UNSPECIFIED, false},
		"delta":       {metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA, true},
		"cumulative":  {metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, true},
		"unknown":     {7, false},
		"negative":    {-1, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sum := sumMetric("s", numberPoint(ts, 1), numberPoint(ts, 2))
			sum.GetSum().AggregationTemporality = tt.temporality
			mapped := MapMetrics(testResourceMetrics(sum), testUpdatedAt, nil)

			if tt.wantStored {
				if len(mapped.Sum) != 2 || len(mapped.Series) != 1 || mapped.Rejected.Total() != 0 {
					t.Fatalf("got %d points, %d series, %d rejected; want 2, 1, 0",
						len(mapped.Sum), len(mapped.Series), mapped.Rejected.Total())
				}
				if got := mapped.Series[0].AggregationTemporality; got != AggregationTemporality(tt.temporality) {
					t.Errorf("AggregationTemporality = %d, want %d", got, tt.temporality)
				}
				return
			}
			if len(mapped.Sum) != 0 || len(mapped.Series) != 0 || mapped.Rejected.Total() != 2 {
				t.Fatalf("got %d points, %d series, %d rejected; want 0, 0, 2",
					len(mapped.Sum), len(mapped.Series), mapped.Rejected.Total())
			}
		})
	}
}

func TestMapMetricsValidatesPoints(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	noRecordedValue := uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)
	series := func(name string) []*commonpb.KeyValue { return []*commonpb.KeyValue{kv("case", strValue(name))} }

	// Each point is its own series, so rejected points must leave no series row.
	mapped := MapMetrics(testResourceMetrics(gaugeMetric("g",
		&metricspb.NumberDataPoint{Attributes: series("no value"), TimeUnixNano: unixNanos(ts)},
		&metricspb.NumberDataPoint{Attributes: series("no timestamp"),
			Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 1}},
		&metricspb.NumberDataPoint{Attributes: series("timestamp overflow"), TimeUnixNano: math.MaxInt64 + 1,
			Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 1}},
		&metricspb.NumberDataPoint{Attributes: series("start overflow"), TimeUnixNano: unixNanos(ts),
			StartTimeUnixNano: math.MaxUint64, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 1}},
		&metricspb.NumberDataPoint{Attributes: series("explicit zero"), TimeUnixNano: unixNanos(ts),
			Value: &metricspb.NumberDataPoint_AsInt{AsInt: 0}},
		&metricspb.NumberDataPoint{Attributes: series("no start time"), TimeUnixNano: unixNanos(ts),
			Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 2}},
		&metricspb.NumberDataPoint{Attributes: series("no recorded value"), TimeUnixNano: unixNanos(ts),
			Flags: noRecordedValue},
	)), testUpdatedAt, nil)

	const wantMessage = "data point timestamp out of range (2 data points); " +
		"data point without timestamp (1 data points); " +
		"number data point without value (1 data points)"
	if got := mapped.Rejected.Message(); got != wantMessage {
		t.Errorf("rejections:\n got %q\nwant %q", got, wantMessage)
	}

	stored := map[string]NumberPointRow{}
	for _, p := range mapped.Gauge {
		stored[seriesFor(t, mapped, p).Attributes["case"]] = p
	}
	if len(mapped.Gauge) != 3 || len(mapped.Series) != 3 {
		t.Fatalf("stored %d points in %d series, want 3 valid points and their 3 series: %v",
			len(mapped.Gauge), len(mapped.Series), stored)
	}
	if p, ok := stored["explicit zero"]; !ok || p.Value != 0 || p.Flags != 0 {
		t.Errorf("expected an explicitly recorded zero, got %+v (present=%t)", p, ok)
	}
	if p := stored["no start time"]; !p.StartTimeUnix.Equal(time.Unix(0, 0)) || p.Value != 2 {
		t.Errorf("point without start time stored as %+v", p)
	}
	if p := stored["no recorded value"]; !math.IsNaN(p.Value) || p.Flags != noRecordedValue {
		t.Errorf("no-recorded-value point stored as %+v, want NaN with the flag kept", p)
	}
}

func TestMapMetricsNoRecordedValueOverridesPayload(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	flags := uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) | 2
	gauge := numberPoint(ts, 7)
	gauge.Flags = flags
	sum := &metricspb.NumberDataPoint{
		TimeUnixNano: unixNanos(ts),
		Flags:        flags,
		Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 0},
	}
	mapped := MapMetrics(testResourceMetrics(gaugeMetric("g", gauge), sumMetric("s", sum)), testUpdatedAt, nil)
	if len(mapped.Gauge) != 1 || len(mapped.Sum) != 1 || mapped.Rejected.Total() != 0 {
		t.Fatalf("expected both markers to be stored, got %+v", mapped)
	}
	for _, p := range []NumberPointRow{mapped.Gauge[0], mapped.Sum[0]} {
		if !math.IsNaN(p.Value) || p.Flags != flags || !p.TimeUnix.Equal(ts) {
			t.Errorf("expected NaN with original flags and timestamp, got %+v", p)
		}
	}
}

func TestMapMetricsObservationTimeRange(t *testing.T) {
	last := time.Date(2106, 2, 7, 6, 28, 15, 999999999, time.UTC)
	mapped := MapMetrics(testResourceMetrics(gaugeMetric("g",
		numberPoint(last, 1),
		numberPoint(last.Add(time.Nanosecond), 2),
		numberPoint(time.Date(2150, 1, 1, 0, 0, 0, 0, time.UTC), 3),
	)), testUpdatedAt, nil)
	if len(mapped.Gauge) != 1 || len(mapped.Series) != 1 || mapped.Rejected.Total() != 2 {
		t.Fatalf("expected only the last supported instant to be stored, got %+v", mapped)
	}
	if !mapped.Gauge[0].TimeUnix.Equal(last) || !mapped.Series[0].Day.Equal(UTCDay(last)) {
		t.Errorf("unexpected point timestamp or series day: %+v", mapped)
	}
}

func TestMapMetricsServiceNameUsesLastDuplicate(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	withServiceNames := func(names ...string) MappedMetrics {
		rms := testResourceMetrics(gaugeMetric("g", numberPoint(ts, 1)))
		attrs := []*commonpb.KeyValue{kv("host.name", strValue("host-1"))}
		for _, name := range names {
			attrs = append(attrs, kv("service.name", strValue(name)))
		}
		rms[0].Resource.Attributes = attrs
		return MapMetrics(rms, testUpdatedAt, nil)
	}

	duplicated := withServiceNames("old", "new").Series[0]
	single := withServiceNames("new").Series[0]

	if duplicated.SeriesID != single.SeriesID {
		t.Errorf("SeriesID differs: %s != %s", duplicated.SeriesID, single.SeriesID)
	}
	for _, s := range []SeriesRow{duplicated, single} {
		if s.ServiceName != "new" || s.ResourceAttributes["service.name"] != "new" {
			t.Errorf("ServiceName %q, resource attribute %q; want both %q",
				s.ServiceName, s.ResourceAttributes["service.name"], "new")
		}
	}
}

func TestMapMetricsIntValues(t *testing.T) {
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	point := &metricspb.NumberDataPoint{TimeUnixNano: unixNanos(ts), Value: &metricspb.NumberDataPoint_AsInt{AsInt: -42}}
	mapped := MapMetrics(testResourceMetrics(gaugeMetric("g", point)), testUpdatedAt, nil)
	if got := mapped.Gauge[0].Value; got != -42 {
		t.Fatalf("Value = %v, want -42", got)
	}
}

func TestAnyValueToString(t *testing.T) {
	tests := map[string]struct {
		in   *commonpb.AnyValue
		want string
	}{
		"nil":    {nil, ""},
		"empty":  {&commonpb.AnyValue{}, ""},
		"string": {strValue("a<b"), "a<b"},
		"int":    {intValue(-42), "-42"},
		"double": {doubleValue(0.1), "0.1"},
		"bool":   {boolValue(true), "true"},
		"bytes":  {bytesValue([]byte{0xff, 0x00}), "/wA="},
		"array": {
			arrayValue(strValue("a<b"), intValue(1), doubleValue(math.NaN()), boolValue(false), &commonpb.AnyValue{}),
			`["a<b",1,"NaN",false,null]`,
		},
		"kvlist sorted by key, last duplicate wins": {
			kvlistValue(kv("z", intValue(1)), kv("a", bytesValue([]byte("x"))), kv("z", intValue(2))),
			`{"a":"eA==","z":2}`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := anyValueToString(tt.in); got != tt.want {
				t.Fatalf("anyValueToString = %q, want %q", got, tt.want)
			}
		})
	}
}
