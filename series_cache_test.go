package main

import (
	"encoding/binary"
	"runtime"
	"testing"
	"time"
)

var cacheDay = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func cachedRow(n uint64, day time.Time, description string) SeriesRow {
	var id SeriesID
	binary.BigEndian.PutUint64(id[8:], n)
	return SeriesRow{SeriesID: id, Day: day, MetricDescription: description}
}

func cacheKey(r SeriesRow) seriesKey { return seriesKey{id: r.SeriesID, day: r.Day.Unix()} }

func fingerprint(r SeriesRow) uint64 {
	var h seriesHasher
	return h.descriptive(&r)
}

// begin returns a versioned row on a miss and ok=false on a hit.
func begin(c *seriesCache, r SeriesRow) (row SeriesRow, ok bool) {
	skip, version := c.acquire(cacheKey(r), fingerprint(r), time.Now())
	r.UpdatedAt = version
	return r, !skip
}

// write reports whether the cache requested an insert, even if it failed.
func write(t *testing.T, c *seriesCache, r SeriesRow, stored bool) bool {
	t.Helper()
	row, ok := begin(c, r)
	if ok {
		c.resolve([]SeriesRow{row}, stored)
	}
	return ok
}

// skips treats a miss as a failed write, which can invalidate a cached row.
func skips(c *seriesCache, r SeriesRow) bool {
	row, ok := begin(c, r)
	if ok {
		c.resolve([]SeriesRow{row}, false)
	}
	return !ok
}

func TestSeriesCacheSkipsStoredRows(t *testing.T) {
	stored := cachedRow(1, cacheDay, "requests")
	tests := map[string]struct {
		row  SeriesRow
		want bool
	}{
		"same row":            {stored, true},
		"changed description": {cachedRow(1, cacheDay, "all requests"), false},
		"next day":            {cachedRow(1, cacheDay.AddDate(0, 0, 1), "requests"), false},
		"other series":        {cachedRow(2, cacheDay, "requests"), false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := newSeriesCache(10)
			if !write(t, c, stored, true) {
				t.Fatal("first write was skipped")
			}
			row, ok := begin(c, tt.row)
			if ok == tt.want {
				t.Errorf("skip = %t, want %t", !ok, tt.want)
			}
			if ok {
				c.resolve([]SeriesRow{row}, true)
			}
		})
	}
}

func TestSeriesCacheFailedWriteIsNotCached(t *testing.T) {
	c := newSeriesCache(10)
	r := cachedRow(1, cacheDay, "d")
	write(t, c, r, false)
	if skips(c, r) {
		t.Error("a failed write was cached")
	}
}

// ClickHouse may have stored the update despite the error, so the cached row can
// no longer be trusted.
func TestSeriesCacheFailedUpdateDropsCachedRow(t *testing.T) {
	a, b := cachedRow(1, cacheDay, "A"), cachedRow(1, cacheDay, "B")
	for name, rotate := range map[string]bool{"current generation": false, "previous generation": true} {
		t.Run(name, func(t *testing.T) {
			c := newSeriesCache(1)
			write(t, c, a, true)
			if rotate {
				write(t, c, cachedRow(2, cacheDay, ""), true)
			}
			write(t, c, b, false)
			if skips(c, a) {
				t.Error("A was skipped after a failed update to B")
			}
		})
	}
}

func TestSeriesCacheVersionsIncrease(t *testing.T) {
	c := newSeriesCache(10)
	now := cacheDay.Add(time.Hour)
	_, first := c.acquire(cacheKey(cachedRow(1, cacheDay, "")), 0, now)
	_, second := c.acquire(cacheKey(cachedRow(2, cacheDay, "")), 0, now) // same clock reading
	_, third := c.acquire(cacheKey(cachedRow(3, cacheDay, "")), 0, now.Add(-time.Second))
	if !first.Equal(now) || !second.After(first) || !third.After(second) {
		t.Errorf("versions %v, %v, %v: want now, then strictly increasing", first, second, third)
	}
	if first.Location() != time.UTC {
		t.Errorf("version location = %v, want UTC", first.Location())
	}
}

func TestDescriptiveFingerprintCoversStoredOnlyFields(t *testing.T) {
	base := SeriesRow{MetricDescription: "d", ResourceSchemaURL: "r", ScopeSchemaURL: "s", ScopeDroppedAttrCount: 1}
	changes := map[string]func(*SeriesRow){
		"description":         func(r *SeriesRow) { r.MetricDescription = "d2" },
		"resource schema URL": func(r *SeriesRow) { r.ResourceSchemaURL = "r2" },
		"scope schema URL":    func(r *SeriesRow) { r.ScopeSchemaURL = "s2" },
		"dropped attributes":  func(r *SeriesRow) { r.ScopeDroppedAttrCount = 2 },
		// Length prefixes keep field boundaries: "d"+"r" must differ from "dr"+"".
		"field boundary": func(r *SeriesRow) { r.MetricDescription, r.ResourceSchemaURL = "dr", "" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			changed := base
			change(&changed)
			if fingerprint(changed) == fingerprint(base) {
				t.Error("fingerprint did not change")
			}
		})
	}
	// Identity fields and UpdatedAt are not descriptive.
	same := base
	same.MetricName, same.UpdatedAt = "other", time.Now()
	if fingerprint(same) != fingerprint(base) {
		t.Error("fingerprint changed with fields outside the descriptive set")
	}
}

func TestSeriesCacheOverlappingWrites(t *testing.T) {
	a, b := cachedRow(1, cacheDay, "A"), cachedRow(1, cacheDay, "B")

	t.Run("pending write forces a miss", func(t *testing.T) {
		c := newSeriesCache(10)
		write(t, c, a, true)
		pendingB, _ := begin(c, b)
		newerA, ok := begin(c, a) // cached, but B may supersede it
		if !ok {
			t.Fatal("A was skipped while a change to B was pending")
		}
		c.resolve([]SeriesRow{newerA}, true)
		c.resolve([]SeriesRow{pendingB}, true)
		if !skips(c, a) || skips(c, b) {
			t.Error("want A (newest) cached once both resolved")
		}
	})

	t.Run("confirmations reversed", func(t *testing.T) {
		c := newSeriesCache(10)
		olderA, _ := begin(c, a)
		newerB, _ := begin(c, b)
		c.resolve([]SeriesRow{newerB}, true)
		c.resolve([]SeriesRow{olderA}, true)
		if !skips(c, b) || skips(c, a) {
			t.Error("want B (newest) cached, not the later-confirmed A")
		}
	})

	t.Run("newest write fails", func(t *testing.T) {
		// Use a new cache for each check: a miss in skips drops the cached row.
		for _, row := range []SeriesRow{a, b} {
			c := newSeriesCache(10)
			olderA, _ := begin(c, a)
			newerB, _ := begin(c, b)
			c.resolve([]SeriesRow{newerB}, false) // ClickHouse may have stored B.
			c.resolve([]SeriesRow{olderA}, true)
			if skips(c, row) {
				t.Errorf("%s was cached, want nothing: B may be stored and would win over A", row.MetricDescription)
			}
		}
	})

	t.Run("older write fails", func(t *testing.T) {
		c := newSeriesCache(10)
		olderA, _ := begin(c, a)
		newerB, _ := begin(c, b)
		c.resolve([]SeriesRow{olderA}, false)
		c.resolve([]SeriesRow{newerB}, true)
		if !skips(c, b) {
			t.Error("want B cached: it wins over A whether or not A was stored")
		}
	})

	// Eviction while A is pending must not lose that B is newer.
	t.Run("eviction during pending write", func(t *testing.T) {
		c := newSeriesCache(1)
		olderA, _ := begin(c, a)
		newerB, _ := begin(c, b)
		c.resolve([]SeriesRow{newerB}, true)
		for n := uint64(2); n < 6; n++ { // several rotations
			write(t, c, cachedRow(n, cacheDay, ""), true)
		}
		c.resolve([]SeriesRow{olderA}, true)
		if skips(c, a) {
			t.Error("the older A was cached after B was evicted")
		}
	})
}

func TestSeriesCacheRotation(t *testing.T) {
	a, b, c, d := cachedRow(1, cacheDay, ""), cachedRow(2, cacheDay, ""), cachedRow(3, cacheDay, ""), cachedRow(4, cacheDay, "")
	cache := newSeriesCache(2)
	write(t, cache, a, true)
	write(t, cache, b, true)
	write(t, cache, c, true) // current full: {a, b} becomes previous

	if !skips(cache, a) { // hit in previous: moves a to current {c, a}
		t.Fatal("a must survive one rotation")
	}
	write(t, cache, d, true) // current full: {c, a} becomes previous, b is dropped

	for _, tt := range []struct {
		name string
		row  SeriesRow
		want bool
	}{{"a (active)", a, true}, {"b (inactive)", b, false}, {"c", c, true}, {"d", d, true}} {
		if got := skips(cache, tt.row); got != tt.want {
			t.Errorf("%s: skip = %t, want %t", tt.name, got, tt.want)
		}
	}
	if n := len(cache.current) + len(cache.previous); n > 2*cache.size {
		t.Errorf("%d entries, want at most %d", n, 2*cache.size)
	}
	if len(cache.pending) != 0 {
		t.Errorf("%d pending records left, want 0", len(cache.pending))
	}
}

func TestSeriesCacheNil(t *testing.T) {
	var c *seriesCache
	now := time.Now()
	skip, version := c.acquire(cacheKey(cachedRow(1, cacheDay, "")), 0, now)
	if skip || !version.Equal(now) {
		t.Errorf("nil cache: skip = %t, version = %v; want no skip and now", skip, version)
	}
	c.resolve([]SeriesRow{cachedRow(1, cacheDay, "")}, true)
}

// Measure two full generations without pending writes.
func BenchmarkSeriesCacheMemory(b *testing.B) {
	rows := make([]SeriesRow, 2*defaultSeriesCacheSize)
	for i := range rows {
		rows[i] = cachedRow(uint64(i), cacheDay, "")
	}
	fp := fingerprint(rows[0])
	var before, after runtime.MemStats
	for b.Loop() {
		runtime.GC()
		runtime.ReadMemStats(&before)
		c := newSeriesCache(defaultSeriesCacheSize)
		for i := range rows {
			c.mu.Lock()
			c.put(cacheKey(rows[i]), fp)
			c.mu.Unlock()
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(c)
	}
	held := float64(after.HeapAlloc) - float64(before.HeapAlloc)
	b.ReportMetric(held/(1<<20), "MiB")
	b.ReportMetric(held/float64(len(rows)), "B/entry")
}

// Measure cache hits under contention.
func BenchmarkSeriesCacheAcquireParallel(b *testing.B) {
	const n = 100_000
	c := newSeriesCache(defaultSeriesCacheSize)
	keys := make([]seriesKey, n)
	fp := fingerprint(cachedRow(0, cacheDay, ""))
	for i := range keys {
		keys[i] = cacheKey(cachedRow(uint64(i), cacheDay, ""))
		c.put(keys[i], fp)
	}
	now := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.acquire(keys[i%n], fp, now)
			i++
		}
	})
}
