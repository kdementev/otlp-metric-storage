package main

import (
	"encoding/hex"
	"fmt"
)

// SeriesID is a deterministic 128-bit hash of the fields that identify a series.
// ClickHouse stores it as FixedString(16).
type SeriesID [16]byte

// String returns lowercase hexadecimal, equivalent to lower(hex(SeriesID)) in SQL.
func (id SeriesID) String() string {
	return hex.EncodeToString(id[:])
}

// IsZero reports whether the ID is unset.
func (id SeriesID) IsZero() bool {
	return id == SeriesID{}
}

// ParseSeriesID parses the 32-character hex form produced by String.
func ParseSeriesID(s string) (SeriesID, error) {
	var id SeriesID
	if len(s) != hex.EncodedLen(len(id)) {
		return id, fmt.Errorf("series ID must be %d hex characters, got %d", hex.EncodedLen(len(id)), len(s))
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return id, fmt.Errorf("decoding series ID: %w", err)
	}
	return id, nil
}
