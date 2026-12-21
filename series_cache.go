package main

import (
	"sync"
	"time"
)

// Two full generations use about 160 MiB at 80 bytes per entry.
const defaultSeriesCacheSize = 1 << 20

// seriesCache skips unchanged metadata for a series within a UTC day.
// Hits promote entries from the previous generation to the current one.
//
// ClickHouse keeps the highest UpdatedAt, so each writer issues strictly
// increasing versions. Pending writes force misses because they may replace
// the cached row. Tracking them separately preserves ordering across evictions.
//
// Once all writes for a key resolve, only the highest version matters.
// An error on that write invalidates the entry because ClickHouse may have
// stored the row even if the acknowledgement was lost.
type seriesCache struct {
	mu          sync.Mutex
	size        int
	current     map[seriesKey]uint64 // descriptive fingerprint by key
	previous    map[seriesKey]uint64
	pending     map[seriesKey]*pendingSeries
	lastVersion int64
}

// pendingSeries tracks the writes in flight for one key.
type pendingSeries struct {
	writes int // acquired, not yet resolved
	// The newest write resolved in this pending period.
	newestVersion     int64
	newestDescriptive uint64
	newestStored      bool
}

func newSeriesCache(size int) *seriesCache {
	return &seriesCache{
		size:    size,
		current: make(map[seriesKey]uint64),
		pending: make(map[seriesKey]*pendingSeries),
	}
}

// acquire returns skip=true on a cache hit. On a miss, use version as
// UpdatedAt and call resolve exactly once, even if the insert fails.
func (c *seriesCache) acquire(key seriesKey, descriptive uint64, now time.Time) (skip bool, version time.Time) {
	if c == nil {
		return false, now
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.pending[key]
	if p == nil && c.cached(key, descriptive) {
		return true, time.Time{}
	}
	if p == nil {
		p = &pendingSeries{}
		c.pending[key] = p
	}
	p.writes++
	c.lastVersion = max(now.UnixNano(), c.lastVersion+1)
	return false, time.Unix(0, c.lastVersion).UTC()
}

// resolve records whether ClickHouse confirmed the series insert.
func (c *seriesCache) resolve(rows []SeriesRow, stored bool) {
	if c == nil || len(rows) == 0 {
		return
	}
	var h seriesHasher
	descriptive := make([]uint64, len(rows))
	for i := range rows {
		descriptive[i] = h.descriptive(&rows[i])
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range rows {
		key := seriesKey{id: rows[i].SeriesID, day: rows[i].Day.Unix()}
		p := c.pending[key]
		if p == nil {
			continue // not acquired: nothing to resolve
		}
		if version := rows[i].UpdatedAt.UnixNano(); version > p.newestVersion {
			p.newestVersion, p.newestDescriptive, p.newestStored = version, descriptive[i], stored
		}
		if p.writes--; p.writes > 0 {
			continue
		}
		delete(c.pending, key)
		if p.newestStored {
			c.put(key, p.newestDescriptive)
		} else {
			delete(c.current, key)
			delete(c.previous, key)
		}
	}
}

// cached requires c.mu.
func (c *seriesCache) cached(key seriesKey, descriptive uint64) bool {
	if d, ok := c.current[key]; ok {
		return d == descriptive
	}
	if d, ok := c.previous[key]; ok && d == descriptive {
		c.put(key, d)
		return true
	}
	return false
}

// put requires c.mu.
func (c *seriesCache) put(key seriesKey, descriptive uint64) {
	if _, ok := c.current[key]; !ok && len(c.current) >= c.size {
		c.previous, c.current = c.current, make(map[seriesKey]uint64, c.size)
	}
	c.current[key] = descriptive
}
