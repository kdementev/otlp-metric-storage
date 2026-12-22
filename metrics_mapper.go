package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
)

// MappedMetrics is the storage form of one export request.
type MappedMetrics struct {
	// Series holds one row per (Day, SeriesID) referenced by the points,
	// except those the cache already knows, counted by CachedSeries.
	Series       []SeriesRow
	CachedSeries int
	Gauge        []NumberPointRow
	Sum          []NumberPointRow
	// Rejected counts data points that are not stored, by reason.
	Rejected Rejections
}

// Rejections counts rejected data points by reason.
type Rejections map[string]int64

func (r Rejections) add(reason string, n int) {
	if n > 0 {
		r[reason] += int64(n)
	}
}

// Total returns the number of rejected data points.
func (r Rejections) Total() int64 {
	var total int64
	for _, n := range r {
		total += n
	}
	return total
}

// Message summarises the reasons in a stable order, for PartialSuccess.
func (r Rejections) Message() string {
	reasons := make([]string, 0, len(r))
	for reason := range r {
		reasons = append(reasons, reason)
	}
	slices.Sort(reasons)
	for i, reason := range reasons {
		reasons[i] = fmt.Sprintf("%s (%d data points)", reason, r[reason])
	}
	return strings.Join(reasons, "; ")
}

// MapMetrics converts resource metrics to series rows and data point rows.
// With a cache, callers must pass all returned series rows to stored.resolve
// even on failure. A nil cache emits every series with version updatedAt.
func MapMetrics(resourceMetrics []*metricspb.ResourceMetrics, updatedAt time.Time, stored *seriesCache) MappedMetrics {
	m := metricsMapper{
		updatedAt: updatedAt,
		stored:    stored,
		seen:      make(map[seriesKey]struct{}),
		out:       MappedMetrics{Rejected: Rejections{}},
	}
	for _, rm := range resourceMetrics {
		m.mapResource(rm)
	}
	return m.out
}

type seriesKey struct {
	id  SeriesID
	day int64 // Unix seconds of the UTC day
}

type metricsMapper struct {
	hasher    seriesHasher
	updatedAt time.Time
	stored    *seriesCache
	seen      map[seriesKey]struct{} // series handled in this request
	out       MappedMetrics
}

// seriesContext is what all data points of one metric share.
type seriesContext struct {
	resourceHash, scopeHash, streamHash componentHash
	template                            SeriesRow // all fields except Day, SeriesID, Attributes
	descriptive                         uint64    // fingerprint of template's descriptive fields
}

func (m *metricsMapper) mapResource(rm *metricspb.ResourceMetrics) {
	resource := rm.GetResource()
	resourceHash := m.hasher.resource(resource.GetAttributes())
	// Converted once per resource; the map is shared read-only by its series rows.
	resourceAttrs := kvToMap(resource.GetAttributes())
	// From the map, so duplicate keys resolve the same way as in the hash and
	// in ResourceAttributes: the last one wins.
	service := resourceAttrs["service.name"]

	for _, sm := range rm.GetScopeMetrics() {
		scope := sm.GetScope()
		scopeHash := m.hasher.scope(scope.GetName(), scope.GetVersion(), scope.GetAttributes())
		scopeAttrs := kvToMap(scope.GetAttributes())

		for _, metric := range sm.GetMetrics() {
			ctx := seriesContext{
				resourceHash: resourceHash,
				scopeHash:    scopeHash,
				template: SeriesRow{
					MetricName:            metric.GetName(),
					ServiceName:           service,
					MetricUnit:            metric.GetUnit(),
					ResourceAttributes:    resourceAttrs,
					ScopeName:             scope.GetName(),
					ScopeVersion:          scope.GetVersion(),
					ScopeAttributes:       scopeAttrs,
					MetricDescription:     metric.GetDescription(),
					ResourceSchemaURL:     rm.GetSchemaUrl(),
					ScopeSchemaURL:        sm.GetSchemaUrl(),
					ScopeDroppedAttrCount: scope.GetDroppedAttributesCount(),
					UpdatedAt:             m.updatedAt,
				},
			}
			m.mapMetric(ctx, metric)
		}
	}
}

func (m *metricsMapper) mapMetric(ctx seriesContext, metric *metricspb.Metric) {
	switch data := metric.GetData().(type) {
	case *metricspb.Metric_Gauge:
		m.mapNumberPoints(ctx, MetricTypeGauge, AggregationTemporalityUnspecified, false,
			data.Gauge.GetDataPoints(), &m.out.Gauge)
	case *metricspb.Metric_Sum:
		// OTLP requires delta or cumulative for sums; UNSPECIFIED is invalid.
		temporality := data.Sum.GetAggregationTemporality()
		switch temporality {
		case metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
			metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE:
			m.mapNumberPoints(ctx, MetricTypeSum, AggregationTemporality(temporality), data.Sum.GetIsMonotonic(),
				data.Sum.GetDataPoints(), &m.out.Sum)
		default:
			m.out.Rejected.add("sum without delta or cumulative aggregation temporality", len(data.Sum.GetDataPoints()))
		}
	case *metricspb.Metric_Histogram:
		m.out.Rejected.add("histogram metrics are not supported yet", len(data.Histogram.GetDataPoints()))
	case *metricspb.Metric_ExponentialHistogram:
		m.out.Rejected.add("exponential histogram metrics are not supported yet", len(data.ExponentialHistogram.GetDataPoints()))
	case *metricspb.Metric_Summary:
		m.out.Rejected.add("summary metrics are not supported yet", len(data.Summary.GetDataPoints()))
	}
}

func (m *metricsMapper) mapNumberPoints(ctx seriesContext, typ MetricType, temporality AggregationTemporality,
	monotonic bool, points []*metricspb.NumberDataPoint, out *[]NumberPointRow) {
	if len(points) == 0 {
		return
	}
	ctx.template.MetricType = typ
	ctx.template.AggregationTemporality = temporality
	ctx.template.IsMonotonic = monotonic
	ctx.streamHash = m.hasher.stream(ctx.template.MetricName, typ, ctx.template.MetricUnit, temporality, monotonic)
	ctx.descriptive = m.hasher.descriptive(&ctx.template)

	for _, dp := range points {
		// Validate before hashing, so invalid points create no series rows.
		value, reason := validateNumberPoint(dp)
		if reason != "" {
			m.out.Rejected.add(reason, 1)
			continue
		}
		id := m.hasher.seriesID(ctx.resourceHash, ctx.scopeHash, ctx.streamHash, dp.GetAttributes())
		timestamp := nanosToTime(dp.GetTimeUnixNano())
		m.addSeries(ctx, id, UTCDay(timestamp), dp.GetAttributes())
		*out = append(*out, NumberPointRow{
			SeriesID:      id,
			StartTimeUnix: nanosToTime(dp.GetStartTimeUnixNano()),
			TimeUnix:      timestamp,
			Value:         value,
			Flags:         dp.GetFlags(),
		})
	}
}

// The hourly sorting key uses DateTime (UInt32 seconds), whose range is
// narrower than both the series Date and the point DateTime64(9).
const maxObservationNanos = (math.MaxUint32+1)*uint64(time.Second) - 1

// validateNumberPoint returns the point's value or its rejection reason.
func validateNumberPoint(dp *metricspb.NumberDataPoint) (value float64, reason string) {
	switch {
	case dp.GetTimeUnixNano() == 0:
		return 0, "data point without timestamp"
	case dp.GetTimeUnixNano() > maxObservationNanos || dp.GetStartTimeUnixNano() > math.MaxInt64:
		return 0, "data point timestamp out of range"
	case dp.GetFlags()&uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0:
		// Staleness markers override any numeric payload. Keep Flags for queries.
		return math.NaN(), ""
	}
	switch v := dp.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble, ""
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt), ""
	}
	return 0, "number data point without value"
}

// addSeries defers allocating point attributes until a series needs writing.
func (m *metricsMapper) addSeries(ctx seriesContext, id SeriesID, day time.Time, attrs []*commonpb.KeyValue) {
	key := seriesKey{id: id, day: day.Unix()}
	if _, ok := m.seen[key]; ok {
		return
	}
	m.seen[key] = struct{}{}
	skip, version := m.stored.acquire(key, ctx.descriptive, m.updatedAt)
	if skip {
		m.out.CachedSeries++
		return
	}
	row := ctx.template
	row.UpdatedAt = version
	row.Day = day
	row.SeriesID = id
	row.Attributes = kvToMap(attrs)
	m.out.Series = append(m.out.Series, row)
}

// kvToMap discards OTLP value types. Compute SeriesID before calling it.
func kvToMap(attrs []*commonpb.KeyValue) map[string]string {
	m := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		m[kv.GetKey()] = anyValueToString(kv.GetValue())
	}
	return m
}

// anyValueToString returns the stored form of an attribute value. It must be
// deterministic: equal values always produce equal strings.
func anyValueToString(v *commonpb.AnyValue) string {
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(v.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(v.DoubleValue, 'g', -1, 64)
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(v.BoolValue)
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(v.BytesValue)
	case *commonpb.AnyValue_ArrayValue, *commonpb.AnyValue_KvlistValue:
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		// Cannot fail: anyValueToJSON only produces JSON-encodable values.
		_ = enc.Encode(anyValueToJSON(&commonpb.AnyValue{Value: v}))
		return strings.TrimSuffix(buf.String(), "\n")
	default:
		return ""
	}
}

// anyValueToJSON converts a value to plain Go values for encoding/json, which
// sorts map keys. Duplicate keys in key-value lists: the last one wins.
func anyValueToJSON(v *commonpb.AnyValue) any {
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_IntValue:
		return v.IntValue
	case *commonpb.AnyValue_DoubleValue:
		if math.IsNaN(v.DoubleValue) || math.IsInf(v.DoubleValue, 0) {
			return strconv.FormatFloat(v.DoubleValue, 'g', -1, 64) // JSON has no NaN or Inf
		}
		return v.DoubleValue
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue
	case *commonpb.AnyValue_BytesValue:
		return v.BytesValue // encoding/json writes base64
	case *commonpb.AnyValue_ArrayValue:
		values := v.ArrayValue.GetValues()
		out := make([]any, len(values))
		for i, elem := range values {
			out[i] = anyValueToJSON(elem)
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		out := make(map[string]any, len(v.KvlistValue.GetValues()))
		for _, kv := range v.KvlistValue.GetValues() {
			out[kv.GetKey()] = anyValueToJSON(kv.GetValue())
		}
		return out
	default:
		return nil
	}
}

// nanosToTime converts OTLP nanoseconds since the epoch to a UTC time.
func nanosToTime(nanos uint64) time.Time {
	return time.Unix(0, int64(nanos)).UTC()
}
