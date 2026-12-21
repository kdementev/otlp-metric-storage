package main

import "testing"

func TestSeriesIDHexRoundTrip(t *testing.T) {
	id := SeriesID{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0xff}
	const want = "000102030405060708090a0b0c0d0eff"

	if got := id.String(); got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	parsed, err := ParseSeriesID(want)
	if err != nil {
		t.Fatalf("ParseSeriesID: %v", err)
	}
	if parsed != id {
		t.Fatalf("ParseSeriesID = %v, want %v", parsed, id)
	}
}

func TestParseSeriesIDRejectsInvalidInput(t *testing.T) {
	for name, in := range map[string]string{
		"empty":     "",
		"too short": "0001",
		"too long":  "000102030405060708090a0b0c0d0eff00",
		"not hex":   "zz0102030405060708090a0b0c0d0eff",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseSeriesID(in); err == nil {
				t.Fatalf("ParseSeriesID(%q) succeeded, want error", in)
			}
		})
	}
}

func TestSeriesIDIsZero(t *testing.T) {
	if !(SeriesID{}).IsZero() {
		t.Error("IsZero() = false for the zero value")
	}
	if (SeriesID{15: 1}).IsZero() {
		t.Error("IsZero() = true for a non-zero ID")
	}
}
