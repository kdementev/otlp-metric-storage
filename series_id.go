package main

import "encoding/hex"

// SeriesID is a deterministic 128-bit hash of the fields that identify a series.
// ClickHouse stores it as FixedString(16).
type SeriesID [16]byte

// String returns lowercase hexadecimal, equivalent to lower(hex(SeriesID)) in SQL.
func (id SeriesID) String() string {
	return hex.EncodeToString(id[:])
}
