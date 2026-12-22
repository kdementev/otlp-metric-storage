package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// MetricType mirrors the ClickHouse MetricType enum.
type MetricType int8

const (
	MetricTypeGauge                MetricType = 1
	MetricTypeSum                  MetricType = 2
	MetricTypeHistogram            MetricType = 3
	MetricTypeExponentialHistogram MetricType = 4
	MetricTypeSummary              MetricType = 5
)

// AggregationTemporality matches the OTLP and ClickHouse enum values.
type AggregationTemporality int8

const (
	AggregationTemporalityUnspecified AggregationTemporality = 0
	AggregationTemporalityDelta       AggregationTemporality = 1
	AggregationTemporalityCumulative  AggregationTemporality = 2
)

// SeriesRow describes a series for one active UTC day.
type SeriesRow struct {
	// Use UTCDay for the point timestamp. The driver encodes Date in the supplied time zone.
	Day      time.Time
	SeriesID SeriesID

	// Series identity.
	MetricName             string
	ServiceName            string
	MetricType             MetricType
	MetricUnit             string
	AggregationTemporality AggregationTemporality
	IsMonotonic            bool
	ResourceAttributes     map[string]string
	ScopeName              string
	ScopeVersion           string
	ScopeAttributes        map[string]string
	Attributes             map[string]string

	// Descriptive metadata excluded from SeriesID.
	MetricDescription     string
	ResourceSchemaURL     string
	ScopeSchemaURL        string
	ScopeDroppedAttrCount uint32
	UpdatedAt             time.Time
}

// NumberPointRow is one gauge or sum data point.
type NumberPointRow struct {
	SeriesID      SeriesID
	StartTimeUnix time.Time
	TimeUnix      time.Time
	Value         float64
	Flags         uint32
}

// UTCDay returns midnight at the start of t's UTC day.
func UTCDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// MetricsStore implementations must support concurrent inserts.
type MetricsStore interface {
	CreateTables(ctx context.Context) error
	InsertSeries(ctx context.Context, rows []SeriesRow) error
	InsertGauge(ctx context.Context, rows []NumberPointRow) error
	InsertSum(ctx context.Context, rows []NumberPointRow) error
	Close() error
}

// rowError is an insert failure caused by the row of one series.
type rowError struct {
	seriesID SeriesID
	err      error
}

func (e *rowError) Error() string { return fmt.Sprintf("series %s: %v", e.seriesID, e.err) }
func (e *rowError) Unwrap() error { return e.err }

// ClickHouseConfig selects an existing database over the native protocol.
type ClickHouseConfig struct {
	Addr     string
	Database string
	Username string
	Password string
	MaxConns int // Zero uses the driver's pool limits.
}

// ClickHouseMetricsStore shares a connection pool across exports.
type ClickHouseMetricsStore struct {
	conn driver.Conn
}

// NewClickHouseMetricsStore connects to ClickHouse and verifies the connection.
func NewClickHouseMetricsStore(ctx context.Context, cfg ClickHouseConfig) (*ClickHouseMetricsStore, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{cfg.Addr},
		Auth: clickhouse.Auth{
			Database: cfg.Database,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
			// Let ClickHouse batch inserts and report flush errors to Export.
			"async_insert":          1,
			"wait_for_async_insert": 1,
			// Override profile defaults here because ClickHouse 26.2 gives
			// deduplicate_insert precedence over async_insert_deduplicate.
			"deduplicate_insert": "enable",
		},
		// Also limits the wait for a free pooled connection.
		DialTimeout:  5 * time.Second,
		MaxOpenConns: cfg.MaxConns,
		MaxIdleConns: cfg.MaxConns,
	})
	if err != nil {
		return nil, fmt.Errorf("opening clickhouse connection: %w", err)
	}
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pinging clickhouse: %w", err)
	}
	return &ClickHouseMetricsStore{conn: conn}, nil
}

// CreateTables creates missing tables without altering existing ones.
func (s *ClickHouseMetricsStore) CreateTables(ctx context.Context) error {
	for _, ddl := range schemaDDL() {
		if err := s.conn.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("creating table: %w", err)
		}
	}
	return nil
}

// InsertSeries writes a batch of series. During merges, ClickHouse keeps
// the latest UpdatedAt for each (Day, SeriesID).
func (s *ClickHouseMetricsStore) InsertSeries(ctx context.Context, rows []SeriesRow) error {
	if len(rows) == 0 {
		return nil
	}
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO "+seriesTable+` (
		Day, SeriesID, MetricName, ServiceName, MetricType, MetricUnit,
		AggregationTemporality, IsMonotonic, ResourceAttributes, ScopeName,
		ScopeVersion, ScopeAttributes, Attributes, MetricDescription,
		ResourceSchemaUrl, ScopeSchemaUrl, ScopeDroppedAttrCount, UpdatedAt)`)
	if err != nil {
		return fmt.Errorf("preparing series batch: %w", err)
	}
	// Release the connection if Append fails.
	defer func() { _ = batch.Abort() }()

	for i := range rows {
		r := &rows[i]
		if err := batch.Append(
			r.Day,
			r.SeriesID[:],
			r.MetricName,
			r.ServiceName,
			int8(r.MetricType),
			r.MetricUnit,
			int8(r.AggregationTemporality),
			r.IsMonotonic,
			r.ResourceAttributes,
			r.ScopeName,
			r.ScopeVersion,
			r.ScopeAttributes,
			r.Attributes,
			r.MetricDescription,
			r.ResourceSchemaURL,
			r.ScopeSchemaURL,
			r.ScopeDroppedAttrCount,
			r.UpdatedAt,
		); err != nil {
			return fmt.Errorf("appending series row: %w", &rowError{seriesID: r.SeriesID, err: err})
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("sending series batch: %w", err)
	}
	return nil
}

// InsertGauge batch-inserts gauge data points.
func (s *ClickHouseMetricsStore) InsertGauge(ctx context.Context, rows []NumberPointRow) error {
	return s.insertNumberPoints(ctx, gaugeTable, rows)
}

// InsertSum batch-inserts sum data points.
func (s *ClickHouseMetricsStore) InsertSum(ctx context.Context, rows []NumberPointRow) error {
	return s.insertNumberPoints(ctx, sumTable, rows)
}

func (s *ClickHouseMetricsStore) insertNumberPoints(ctx context.Context, table string, rows []NumberPointRow) error {
	if len(rows) == 0 {
		return nil
	}
	batch, err := s.conn.PrepareBatch(ctx,
		"INSERT INTO "+table+" (SeriesID, StartTimeUnix, TimeUnix, Value, Flags)")
	if err != nil {
		return fmt.Errorf("preparing %s batch: %w", table, err)
	}
	// Release the connection if Append fails.
	defer func() { _ = batch.Abort() }()

	for i := range rows {
		r := &rows[i]
		if err := batch.Append(r.SeriesID[:], r.StartTimeUnix, r.TimeUnix, r.Value, r.Flags); err != nil {
			return fmt.Errorf("appending %s row: %w", table, &rowError{seriesID: r.SeriesID, err: err})
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("sending %s batch: %w", table, err)
	}
	return nil
}

// Close releases the pool. Call it only after exports have drained.
func (s *ClickHouseMetricsStore) Close() error {
	return s.conn.Close()
}
