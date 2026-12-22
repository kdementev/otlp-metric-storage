package main

import "testing"

func TestSeriesIDString(t *testing.T) {
	id := SeriesID{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0xff}
	const want = "000102030405060708090a0b0c0d0eff"

	if got := id.String(); got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}
