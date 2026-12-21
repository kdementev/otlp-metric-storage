package main

import (
	"encoding/binary"
	"math"
	"slices"
	"strings"

	"github.com/zeebo/xxh3"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// seriesIDScheme versions the SeriesID encoding. Any change to what is hashed
// or how it is encoded changes every SeriesID, which splits every series at
// deploy time, so it must bump this version and be treated as a migration.
// TestSeriesIDGolden fails on accidental changes.
const seriesIDScheme byte = 1

// Component tags keep encodings of different components from colliding.
const (
	tagResource byte = 1
	tagScope    byte = 2
	tagStream   byte = 3
)

// Value type tags. Hashing them keeps differently typed values distinct
// (int 42 vs string "42"), as in the OTel data model.
const (
	tagEmpty  byte = 0
	tagString byte = 1
	tagBool   byte = 2
	tagInt    byte = 3
	tagDouble byte = 4
	tagBytes  byte = 5
	tagArray  byte = 6
	tagKVList byte = 7
)

// componentHash is the XXH3-128 hash of one SeriesID component.
type componentHash [16]byte

// seriesHasher computes SeriesIDs. Resource, scope and stream components are
// hashed once each and reused for every data point below them; only data
// point attributes are encoded per point. Not safe for concurrent use.
type seriesHasher struct {
	buf     []byte
	scratch []*commonpb.KeyValue
}

func (h *seriesHasher) hash() componentHash {
	return xxh3.Hash128(h.buf).Bytes()
}

func (h *seriesHasher) resource(attrs []*commonpb.KeyValue) componentHash {
	h.buf = append(h.buf[:0], tagResource)
	h.buf = h.appendAttributes(h.buf, attrs)
	return h.hash()
}

func (h *seriesHasher) scope(name, version string, attrs []*commonpb.KeyValue) componentHash {
	h.buf = append(h.buf[:0], tagScope)
	h.buf = appendString(h.buf, name)
	h.buf = appendString(h.buf, version)
	h.buf = h.appendAttributes(h.buf, attrs)
	return h.hash()
}

func (h *seriesHasher) stream(name string, typ MetricType, unit string, temporality AggregationTemporality, monotonic bool) componentHash {
	h.buf = append(h.buf[:0], tagStream)
	h.buf = appendString(h.buf, name)
	h.buf = append(h.buf, byte(typ))
	h.buf = appendString(h.buf, unit)
	h.buf = append(h.buf, byte(temporality))
	h.buf = appendBool(h.buf, monotonic)
	return h.hash()
}

// seriesID combines the component hashes with the data point attributes.
func (h *seriesHasher) seriesID(resource, scope, stream componentHash, attrs []*commonpb.KeyValue) SeriesID {
	h.buf = append(h.buf[:0], seriesIDScheme)
	h.buf = append(h.buf, resource[:]...)
	h.buf = append(h.buf, scope[:]...)
	h.buf = append(h.buf, stream[:]...)
	h.buf = h.appendAttributes(h.buf, attrs)
	return SeriesID(h.hash())
}

// descriptive fingerprints the stored series fields that SeriesID excludes.
// Only the local cache compares these hashes, so they need no version.
func (h *seriesHasher) descriptive(r *SeriesRow) uint64 {
	h.buf = appendString(h.buf[:0], r.MetricDescription)
	h.buf = appendString(h.buf, r.ResourceSchemaURL)
	h.buf = appendString(h.buf, r.ScopeSchemaURL)
	h.buf = binary.LittleEndian.AppendUint32(h.buf, r.ScopeDroppedAttrCount)
	return xxh3.Hash(h.buf)
}

// appendAttributes encodes attributes sorted by key. For duplicate keys the
// last occurrence wins, matching kvToMap.
func (h *seriesHasher) appendAttributes(b []byte, attrs []*commonpb.KeyValue) []byte {
	// SDKs usually send attributes sorted and unique; only copy otherwise.
	sorted := attrs
	if !strictlySortedByKey(attrs) {
		scratch := append(h.scratch[:0], attrs...)
		slices.SortStableFunc(scratch, func(a, b *commonpb.KeyValue) int {
			return strings.Compare(a.GetKey(), b.GetKey())
		})
		sorted = lastOfEachKey(scratch)
		h.scratch = scratch[:0] // keep the capacity for the next call
	}
	b = binary.AppendUvarint(b, uint64(len(sorted)))
	for _, kv := range sorted {
		b = appendString(b, kv.GetKey())
		b = h.appendValue(b, kv.GetValue())
	}
	return b
}

func (h *seriesHasher) appendValue(b []byte, v *commonpb.AnyValue) []byte {
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return appendString(append(b, tagString), v.StringValue)
	case *commonpb.AnyValue_BoolValue:
		return appendBool(append(b, tagBool), v.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return binary.LittleEndian.AppendUint64(append(b, tagInt), uint64(v.IntValue))
	case *commonpb.AnyValue_DoubleValue:
		f := v.DoubleValue
		if math.IsNaN(f) {
			f = math.NaN() // one canonical NaN: payload bits carry no meaning here
		}
		return binary.LittleEndian.AppendUint64(append(b, tagDouble), math.Float64bits(f))
	case *commonpb.AnyValue_BytesValue:
		return appendString(append(b, tagBytes), string(v.BytesValue))
	case *commonpb.AnyValue_ArrayValue:
		values := v.ArrayValue.GetValues()
		b = binary.AppendUvarint(append(b, tagArray), uint64(len(values)))
		for _, elem := range values {
			b = h.appendValue(b, elem)
		}
		return b
	case *commonpb.AnyValue_KvlistValue:
		return h.appendNestedAttributes(append(b, tagKVList), v.KvlistValue.GetValues())
	default: // nil AnyValue or no value set
		return append(b, tagEmpty)
	}
}

// appendNestedAttributes encodes a key-value list inside a value without
// touching the scratch slice the enclosing attribute list may be using.
func (h *seriesHasher) appendNestedAttributes(b []byte, attrs []*commonpb.KeyValue) []byte {
	saved := h.scratch
	h.scratch = nil
	b = h.appendAttributes(b, attrs)
	h.scratch = saved
	return b
}

func strictlySortedByKey(attrs []*commonpb.KeyValue) bool {
	for i := 1; i < len(attrs); i++ {
		if attrs[i-1].GetKey() >= attrs[i].GetKey() {
			return false
		}
	}
	return true
}

// lastOfEachKey keeps the last element of each run of equal keys in a slice
// stably sorted by key.
func lastOfEachKey(sorted []*commonpb.KeyValue) []*commonpb.KeyValue {
	out := sorted[:0]
	for i, kv := range sorted {
		if i+1 < len(sorted) && sorted[i+1].GetKey() == kv.GetKey() {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}
