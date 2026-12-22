package main

import (
	"math"
	"testing"

	"github.com/zeebo/xxh3"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

func strValue(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func intValue(i int64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: i}}
}

func doubleValue(f float64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: f}}
}

func boolValue(b bool) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: b}}
}

func bytesValue(b []byte) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: b}}
}

func arrayValue(values ...*commonpb.AnyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: values}}}
}

func kvlistValue(kvs ...*commonpb.KeyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: kvs}}}
}

func kv(key string, value *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: value}
}

// seriesIdentity holds every input of a SeriesID.
type seriesIdentity struct {
	resourceAttrs []*commonpb.KeyValue
	scopeName     string
	scopeVersion  string
	scopeAttrs    []*commonpb.KeyValue
	metricName    string
	metricType    MetricType
	unit          string
	temporality   AggregationTemporality
	monotonic     bool
	pointAttrs    []*commonpb.KeyValue
}

func (s seriesIdentity) id(h *seriesHasher) SeriesID {
	return h.seriesID(
		h.resource(s.resourceAttrs),
		h.scope(s.scopeName, s.scopeVersion, s.scopeAttrs),
		h.stream(s.metricName, s.metricType, s.unit, s.temporality, s.monotonic),
		s.pointAttrs,
	)
}

func baseIdentity() seriesIdentity {
	return seriesIdentity{
		resourceAttrs: []*commonpb.KeyValue{kv("host.name", strValue("host-1")), kv("service.name", strValue("checkout"))},
		scopeName:     "io.opentelemetry.http",
		scopeVersion:  "1.2.3",
		scopeAttrs:    []*commonpb.KeyValue{kv("scope.key", strValue("scope.value"))},
		metricName:    "http.server.request.count",
		metricType:    MetricTypeSum,
		unit:          "{request}",
		temporality:   AggregationTemporalityCumulative,
		monotonic:     true,
		pointAttrs:    []*commonpb.KeyValue{kv("http.request.method", strValue("GET")), kv("http.response.status_code", intValue(200))},
	}
}

// The expected value pins the encoding. If this fails, the SeriesID scheme
// changed: every series would get a new ID on deploy. Bump seriesIDScheme
// and treat it as a migration, then update the value.
func TestSeriesIDGolden(t *testing.T) {
	const want = "eec7d9ef64e3364a1e29f0fdf6803bf1"
	if got := baseIdentity().id(&seriesHasher{}).String(); got != want {
		t.Fatalf("SeriesID = %s, want %s", got, want)
	}
}

// Checks the documented byte layout independently of the implementation:
// tag, length-prefixed strings, one byte per enum and flag.
func TestStreamHashEncoding(t *testing.T) {
	encoded := []byte{
		tagStream,
		2, 'r', 'q', // name
		byte(MetricTypeSum),
		2, 'm', 's', // unit
		byte(AggregationTemporalityDelta),
		1, // monotonic
	}
	want := componentHash(xxh3.Hash128(encoded).Bytes())
	got := (&seriesHasher{}).stream("rq", MetricTypeSum, "ms", AggregationTemporalityDelta, true)
	if got != want {
		t.Fatalf("stream hash = %x, want %x", got, want)
	}
}

func TestSeriesIDIgnoresAttributeOrder(t *testing.T) {
	base := baseIdentity()
	reordered := baseIdentity()
	reordered.resourceAttrs = []*commonpb.KeyValue{base.resourceAttrs[1], base.resourceAttrs[0]}
	reordered.pointAttrs = []*commonpb.KeyValue{base.pointAttrs[1], base.pointAttrs[0]}

	if a, b := base.id(&seriesHasher{}), reordered.id(&seriesHasher{}); a != b {
		t.Fatalf("reordered attributes changed the SeriesID: %s != %s", a, b)
	}
}

func TestSeriesIDIgnoresNestedKeyOrder(t *testing.T) {
	sorted := baseIdentity()
	sorted.pointAttrs = []*commonpb.KeyValue{
		kv("a", kvlistValue(kv("x", intValue(1)), kv("y", intValue(2)))),
		kv("b", strValue("b")),
	}
	// Both the outer and the nested list are unsorted, so the hasher sorts
	// a nested list while it is iterating its own sorted copy of the outer.
	unsorted := baseIdentity()
	unsorted.pointAttrs = []*commonpb.KeyValue{
		kv("b", strValue("b")),
		kv("a", kvlistValue(kv("y", intValue(2)), kv("x", intValue(1)))),
	}

	reused := &seriesHasher{}
	want := sorted.id(&seriesHasher{})
	for i := range 3 {
		if got := unsorted.id(reused); got != want {
			t.Fatalf("run %d: unsorted nested attributes gave %s, want %s", i, got, want)
		}
	}
}

func TestSeriesIDDuplicateKeysLastWins(t *testing.T) {
	duplicate := baseIdentity()
	duplicate.pointAttrs = []*commonpb.KeyValue{kv("k", strValue("first")), kv("k", strValue("last"))}
	last := baseIdentity()
	last.pointAttrs = []*commonpb.KeyValue{kv("k", strValue("last"))}

	if a, b := duplicate.id(&seriesHasher{}), last.id(&seriesHasher{}); a != b {
		t.Fatalf("duplicate keys: %s, want the ID of the last value %s", a, b)
	}
	// The stored map must describe the same series.
	if got := kvToMap(duplicate.pointAttrs)["k"]; got != "last" {
		t.Fatalf("kvToMap kept %q for a duplicate key, want %q", got, "last")
	}
}

func TestSeriesIDNilAndEmptyAreEqual(t *testing.T) {
	empty := seriesIdentity{resourceAttrs: []*commonpb.KeyValue{}, scopeAttrs: []*commonpb.KeyValue{}, pointAttrs: []*commonpb.KeyValue{}}
	if a, b := (seriesIdentity{}).id(&seriesHasher{}), empty.id(&seriesHasher{}); a != b {
		t.Fatalf("nil and empty attributes differ: %s != %s", a, b)
	}
}

func TestSeriesIDChangesWithEachIdentifyingField(t *testing.T) {
	withPointAttr := func(value *commonpb.AnyValue) func(*seriesIdentity) {
		return func(s *seriesIdentity) { s.pointAttrs = []*commonpb.KeyValue{kv("k", value)} }
	}
	tests := map[string]struct {
		a, b func(*seriesIdentity)
	}{
		"resource attribute": {
			a: func(s *seriesIdentity) {},
			b: func(s *seriesIdentity) { s.resourceAttrs = append(s.resourceAttrs, kv("pod", strValue("p-1"))) },
		},
		"scope name":       {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.scopeName = "other" }},
		"scope version":    {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.scopeVersion = "1.2.4" }},
		"scope attribute":  {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.scopeAttrs = nil }},
		"metric name":      {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.metricName = "other" }},
		"metric type":      {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.metricType = MetricTypeGauge }},
		"unit":             {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.unit = "ms" }},
		"temporality":      {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.temporality = AggregationTemporalityDelta }},
		"monotonic":        {a: func(s *seriesIdentity) {}, b: func(s *seriesIdentity) { s.monotonic = false }},
		"point attribute":  {a: withPointAttr(strValue("x")), b: withPointAttr(strValue("y"))},
		"int vs string":    {a: withPointAttr(intValue(42)), b: withPointAttr(strValue("42"))},
		"bool vs string":   {a: withPointAttr(boolValue(true)), b: withPointAttr(strValue("true"))},
		"double vs int":    {a: withPointAttr(doubleValue(1)), b: withPointAttr(intValue(1))},
		"bytes vs string":  {a: withPointAttr(bytesValue([]byte("x"))), b: withPointAttr(strValue("x"))},
		"empty vs string":  {a: withPointAttr(&commonpb.AnyValue{}), b: withPointAttr(strValue(""))},
		"array order":      {a: withPointAttr(arrayValue(intValue(1), intValue(2))), b: withPointAttr(arrayValue(intValue(2), intValue(1)))},
		"array vs kvlist":  {a: withPointAttr(arrayValue()), b: withPointAttr(kvlistValue())},
		"nested value":     {a: withPointAttr(kvlistValue(kv("x", intValue(1)))), b: withPointAttr(kvlistValue(kv("x", intValue(2))))},
		"positive vs -0.0": {a: withPointAttr(doubleValue(0)), b: withPointAttr(doubleValue(math.Copysign(0, -1)))},
		// Length prefixes keep field boundaries: "ab"+"c" must differ from "a"+"bc".
		// Where a type tag separates the strings, they contain the tag (\x01 is
		// tagString), so that only the prefixes tell the variants apart.
		"framing: key/value": {
			a: func(s *seriesIdentity) { s.pointAttrs = []*commonpb.KeyValue{kv("a\x01b", strValue("c"))} },
			b: func(s *seriesIdentity) { s.pointAttrs = []*commonpb.KeyValue{kv("a", strValue("b\x01c"))} },
		},
		"framing: scope name/version": {
			a: func(s *seriesIdentity) { s.scopeName, s.scopeVersion = "ab", "c" },
			b: func(s *seriesIdentity) { s.scopeName, s.scopeVersion = "a", "bc" },
		},
		"framing: array elements": {
			a: withPointAttr(arrayValue(strValue("a\x01b"), strValue("c"))),
			b: withPointAttr(arrayValue(strValue("a"), strValue("b\x01c"))),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a, b := baseIdentity(), baseIdentity()
			tt.a(&a)
			tt.b(&b)
			if idA, idB := a.id(&seriesHasher{}), b.id(&seriesHasher{}); idA == idB {
				t.Fatalf("both variants have SeriesID %s", idA)
			}
		})
	}
}

func TestSeriesIDCanonicalNaN(t *testing.T) {
	// Explicit payloads: math.NaN() itself is 0x7ff8000000000001 in Go, so it
	// cannot serve as the "other" NaN.
	nanA, nanB := math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0x7ff8000000000042)
	if math.Float64bits(nanA) == math.Float64bits(nanB) {
		t.Fatal("fixture must use two distinct NaN payloads")
	}
	quiet, other := baseIdentity(), baseIdentity()
	quiet.pointAttrs = []*commonpb.KeyValue{kv("k", doubleValue(nanA))}
	other.pointAttrs = []*commonpb.KeyValue{kv("k", doubleValue(nanB))}
	if a, b := quiet.id(&seriesHasher{}), other.id(&seriesHasher{}); a != b {
		t.Fatalf("NaN payloads gave different IDs: %s != %s", a, b)
	}
}
