package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// failingBatchConn prepares batches that reject the second row.
type failingBatchConn struct{ driver.Conn }

func (failingBatchConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return &failingBatch{}, nil
}

var errAppend = errors.New("append failed")

type failingBatch struct {
	driver.Batch
	rows int
}

func (b *failingBatch) Append(...any) error {
	if b.rows++; b.rows == 2 {
		return errAppend
	}
	return nil
}

func (b *failingBatch) Abort() error { return nil }

func TestInsertErrorIdentifiesSeries(t *testing.T) {
	store := &ClickHouseMetricsStore{conn: failingBatchConn{}}
	valid, invalid := SeriesID{1}, SeriesID{2}
	points := []NumberPointRow{{SeriesID: valid}, {SeriesID: invalid}}

	errs := map[string]error{
		"series": store.InsertSeries(t.Context(), []SeriesRow{{SeriesID: valid}, {SeriesID: invalid}}),
		"gauge":  store.InsertGauge(t.Context(), points),
		"sum":    store.InsertSum(t.Context(), points),
	}
	for name, err := range errs {
		var row *rowError
		if !errors.As(err, &row) || row.seriesID != invalid || !errors.Is(err, errAppend) {
			t.Errorf("%s insert: error = %v, want %v for series %s", name, err, errAppend, invalid)
		}
	}
}

func TestSeriesIDFixedStringScan(t *testing.T) {
	for _, width := range []int{15, 16, 17} {
		typ := column.Type(fmt.Sprintf("FixedString(%d)", width))
		t.Run(string(typ), func(t *testing.T) {
			col, err := typ.Column("SeriesID", nil)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte{0xff, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
			if err := col.AppendRow(data[:width]); err != nil {
				t.Fatal(err)
			}
			var id SeriesID
			err = col.ScanRow(&id, 0)
			if width != 16 {
				if err == nil {
					t.Errorf("scanned %s into SeriesID, want a size error", typ)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if id != SeriesID(data[:16]) {
				t.Errorf("scanned %s, want %x", id, data[:16])
			}
		})
	}
}

func TestUTCDay(t *testing.T) {
	tokyo := time.FixedZone("UTC+9", 9*60*60)
	newYork := time.FixedZone("UTC-5", -5*60*60)

	tests := map[string]struct {
		in   time.Time
		want time.Time
	}{
		"utc midday": {
			in:   time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC),
			want: time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC),
		},
		"local date ahead of utc": {
			// 2026-03-11 01:00 in Tokyo is 2026-03-10 16:00 UTC.
			in:   time.Date(2026, 3, 11, 1, 0, 0, 0, tokyo),
			want: time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC),
		},
		"local date behind utc": {
			// 2026-03-10 22:00 in New York is 2026-03-11 03:00 UTC.
			in:   time.Date(2026, 3, 10, 22, 0, 0, 0, newYork),
			want: time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC),
		},
		"last nanosecond of the day": {
			in:   time.Date(2026, 3, 10, 23, 59, 59, 999_999_999, time.UTC),
			want: time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := UTCDay(tt.in)
			if !got.Equal(tt.want) || got.Location() != time.UTC {
				t.Fatalf("UTCDay(%v) = %v, want %v in UTC", tt.in, got, tt.want)
			}
		})
	}
}
