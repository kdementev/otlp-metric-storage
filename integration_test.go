//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const (
	testClickHouseUser     = "default"
	testClickHousePassword = "test"
)

var testClickHouseAddr string

func TestMain(m *testing.M) {
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, "clickhouse/clickhouse-server:26.2",
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithEnv(map[string]string{
			"CLICKHOUSE_USER":     testClickHouseUser,
			"CLICKHOUSE_PASSWORD": testClickHousePassword,
			// Lets tests create users and settings profiles.
			"CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForListeningPort("9000/tcp").WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		log.Fatalf("starting clickhouse container: %v", err)
	}
	host, err := ctr.Host(ctx)
	if err != nil {
		log.Fatalf("getting container host: %v", err)
	}
	port, err := ctr.MappedPort(ctx, "9000/tcp")
	if err != nil {
		log.Fatalf("getting mapped port: %v", err)
	}
	testClickHouseAddr = net.JoinHostPort(host, port.Port())

	code := m.Run()
	if err := ctr.Terminate(ctx); err != nil {
		log.Printf("terminating clickhouse container: %v", err)
	}
	os.Exit(code)
}

var nonIdentifierChars = regexp.MustCompile(`[^a-z0-9_]+`)

// newTestStore creates an isolated database for each test invocation.
func newTestStore(t *testing.T) *ClickHouseMetricsStore {
	t.Helper()
	database := "test_" + nonIdentifierChars.ReplaceAllString(strings.ToLower(t.Name()), "_")

	adminExec(t, "DROP DATABASE IF EXISTS "+database+" SYNC")
	adminExec(t, "CREATE DATABASE "+database)
	t.Cleanup(func() { adminExec(t, "DROP DATABASE IF EXISTS "+database+" SYNC") })

	store, err := openMetricsStore(context.Background(), testClickHouseConfig(database))
	if err != nil {
		t.Fatalf("opening store in %s: %v", database, err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestStartupChecksExistingTables(t *testing.T) {
	const window = "non_replicated_deduplication_window"
	recreate := func(table, ddl, old, new string) []string {
		if !strings.Contains(ddl, old) {
			t.Fatalf("DDL of %s does not contain %q", table, old)
		}
		return []string{"DROP TABLE " + table + " SYNC", strings.Replace(ddl, old, new, 1)}
	}
	gaugeDDL := pointTableDDL(gaugeTable, numberPointColumns)
	_, gaugeEngineClause, _ := strings.Cut(gaugeDDL, "ENGINE = ")
	tests := map[string]struct {
		change []string
		want   []string // Expected error fragments. Empty means startup should succeed.
	}{
		"current tables": {},
		"larger window": {
			change: []string{"ALTER TABLE " + gaugeTable + " MODIFY SETTING " + window + " = 20000"},
		},
		"millisecond series versions": {
			change: recreate(seriesTable, seriesTableDDL, "DateTime64(9, 'UTC')", "DateTime64(3, 'UTC')"),
			want:   []string{seriesTable, "UpdatedAt", "DateTime64(3, 'UTC')", "DateTime64(9, 'UTC')"},
		},
		"extra column": {
			change: []string{"ALTER TABLE " + gaugeTable + " ADD COLUMN Note String"},
		},
		"series sorting key without SeriesID": {
			change: recreate(seriesTable, seriesTableDDL, "ServiceName, SeriesID)", "ServiceName)"),
			want:   []string{seriesTable + `: sorting key is "Day, MetricName, ServiceName", want "Day, MetricName, ServiceName, SeriesID"`},
		},
		"series engine without version": {
			change: recreate(seriesTable, seriesTableDDL, "ReplacingMergeTree(UpdatedAt)", "ReplacingMergeTree"),
			want:   []string{seriesTable + `: engine is "ReplacingMergeTree", want "ReplacingMergeTree(UpdatedAt)"`},
		},
		"point engine without storage": {
			change: recreate(gaugeTable, gaugeDDL, gaugeEngineClause, "Null"),
			want:   []string{gaugeTable + `: engine is "Null", want "MergeTree"`},
		},
		"point column missing": {
			change: []string{"ALTER TABLE " + gaugeTable + " DROP COLUMN Flags"},
			want:   []string{gaugeTable + ": column Flags UInt32 is missing"},
		},
		"point column not insertable": {
			change: []string{"ALTER TABLE " + sumTable + " MODIFY COLUMN Flags UInt32 MATERIALIZED 0"},
			want:   []string{sumTable + ": column Flags UInt32 is missing or not insertable"},
		},
		"every problem is reported": {
			change: []string{
				"ALTER TABLE " + gaugeTable + " MODIFY SETTING " + window + " = 100",
				"ALTER TABLE " + sumTable + " RESET SETTING " + window,
			},
			want: []string{gaugeTable + ": " + window + " is 100", sumTable + ": " + window + " is 0"},
		},
		// The original schema used the same table names.
		"original wide table": {
			change: []string{
				"DROP TABLE " + gaugeTable + " SYNC",
				"CREATE TABLE " + gaugeTable + " (ServiceName String, TimeUnix DateTime64(9), Value Float64)" +
					" ENGINE = MergeTree ORDER BY (ServiceName, TimeUnix)",
			},
			want: []string{gaugeTable, window},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			store := newTestStore(t)
			for _, statement := range tt.change {
				if err := store.conn.Exec(t.Context(), statement); err != nil {
					t.Fatalf("executing %q: %v", statement, err)
				}
			}
			var database string
			if err := store.conn.QueryRow(t.Context(), "SELECT currentDatabase()").Scan(&database); err != nil {
				t.Fatalf("reading database: %v", err)
			}

			restarted, err := openMetricsStore(t.Context(), testClickHouseConfig(database))
			if err == nil {
				defer restarted.Close()
			}
			if len(tt.want) == 0 {
				if err != nil {
					t.Fatalf("startup: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("startup succeeded with incompatible tables")
			}
			for _, part := range tt.want {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("startup error %q does not mention %q", err, part)
				}
			}
		})
	}
}

// Catch new writer columns missing from the independent startup checks.
func TestSchemaCheckCoversWrittenColumns(t *testing.T) {
	store := newTestStore(t)
	for _, want := range expectedTables() {
		if !slices.Contains([]string{seriesTable, gaugeTable, sumTable}, want.name) {
			continue
		}
		got, err := store.readTableDefinition(t.Context(), want.name)
		if err != nil {
			t.Fatalf("reading %s: %v", want.name, err)
		}
		if !maps.Equal(got.columns, want.columns) {
			t.Errorf("table %s: columns = %v, checked columns = %v", want.name, got.columns, want.columns)
		}
	}
}

// adminExec runs a statement on the shared container's default database.
func adminExec(t *testing.T, statement string) {
	t.Helper()
	ctx := context.Background()
	admin, err := NewClickHouseMetricsStore(ctx, testClickHouseConfig("default"))
	if err != nil {
		t.Fatalf("connecting to clickhouse: %v", err)
	}
	defer func() { _ = admin.Close() }()
	if err := admin.conn.Exec(ctx, statement); err != nil {
		t.Fatalf("executing %q: %v", statement, err)
	}
}

func testClickHouseConfig(database string) ClickHouseConfig {
	return ClickHouseConfig{
		Addr:     testClickHouseAddr,
		Database: database,
		Username: testClickHouseUser,
		Password: testClickHousePassword,
	}
}

func TestCreateTables(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	// CreateTables must be safe to run on every start.
	if err := store.CreateTables(ctx); err != nil {
		t.Fatalf("creating tables a second time: %v", err)
	}

	const pointSortingKey = "toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix)"
	expected := map[string]struct{ engine, partitionKey, sortingKey string }{
		seriesTable:               {"ReplacingMergeTree", "toYYYYMM(Day)", "Day, MetricName, ServiceName, SeriesID"},
		gaugeTable:                {"MergeTree", "toDate(TimeUnix)", pointSortingKey},
		sumTable:                  {"MergeTree", "toDate(TimeUnix)", pointSortingKey},
		histogramTable:            {"MergeTree", "toDate(TimeUnix)", pointSortingKey},
		exponentialHistogramTable: {"MergeTree", "toDate(TimeUnix)", pointSortingKey},
		summaryTable:              {"MergeTree", "toDate(TimeUnix)", pointSortingKey},
	}

	rows, err := store.conn.Query(ctx,
		"SELECT name, engine, partition_key, sorting_key FROM system.tables WHERE database = currentDatabase()")
	if err != nil {
		t.Fatalf("querying system.tables: %v", err)
	}
	defer rows.Close()

	seen := map[string]bool{}
	for rows.Next() {
		var name, engine, partitionKey, sortingKey string
		if err := rows.Scan(&name, &engine, &partitionKey, &sortingKey); err != nil {
			t.Fatalf("scanning system.tables: %v", err)
		}
		want, ok := expected[name]
		if !ok {
			t.Errorf("unexpected table %s", name)
			continue
		}
		seen[name] = true
		if engine != want.engine || partitionKey != want.partitionKey || sortingKey != want.sortingKey {
			t.Errorf("table %s:\n got engine=%q partition=%q sorting=%q\nwant engine=%q partition=%q sorting=%q",
				name, engine, partitionKey, sortingKey, want.engine, want.partitionKey, want.sortingKey)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating system.tables: %v", err)
	}
	for name := range expected {
		if !seen[name] {
			t.Errorf("table %s was not created", name)
		}
	}
}

func testSeriesRow(id SeriesID, day time.Time) SeriesRow {
	return SeriesRow{
		Day:                    day,
		SeriesID:               id,
		MetricName:             "http.server.request.count",
		ServiceName:            "checkout",
		MetricType:             MetricTypeSum,
		MetricUnit:             "{request}",
		AggregationTemporality: AggregationTemporalityCumulative,
		IsMonotonic:            true,
		ResourceAttributes:     map[string]string{"service.name": "checkout", "host.name": "host-1"},
		ScopeName:              "io.opentelemetry.http",
		ScopeVersion:           "1.2.3",
		ScopeAttributes:        map[string]string{"scope.key": "scope.value"},
		Attributes:             map[string]string{"http.request.method": "GET", "http.response.status_code": "200"},
		MetricDescription:      "Number of HTTP requests",
		ResourceSchemaURL:      "https://opentelemetry.io/schemas/1.27.0",
		ScopeSchemaURL:         "https://opentelemetry.io/schemas/1.26.0",
		ScopeDroppedAttrCount:  1,
		UpdatedAt:              time.Date(2026, 1, 2, 12, 0, 0, 123_000_000, time.UTC),
	}
}

func assertCount(t *testing.T, store *ClickHouseMetricsStore, query string, want uint64) {
	t.Helper()
	var got uint64
	if err := store.conn.QueryRow(t.Context(), query).Scan(&got); err != nil {
		t.Fatalf("counting rows: %v\n%s", err, query)
	}
	if got != want {
		t.Errorf("got %d rows, want %d\n%s", got, want, query)
	}
}

func TestInsertSeriesAndPointsRoundTrip(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	now := time.Date(2026, 1, 2, 10, 0, 0, 123456789, time.UTC)
	day := UTCDay(now)
	sumID := SeriesID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	gaugeID := SeriesID{0xff, 0xfe}

	sumSeries := testSeriesRow(sumID, day)
	gaugeSeries := testSeriesRow(gaugeID, day)
	gaugeSeries.MetricName = "system.cpu.utilization"
	gaugeSeries.MetricDescription = "CPU utilization"
	gaugeSeries.Attributes = map[string]string{"cpu": "0"}
	gaugeSeries.MetricType = MetricTypeGauge
	gaugeSeries.MetricUnit = "1"
	gaugeSeries.AggregationTemporality = AggregationTemporalityUnspecified
	gaugeSeries.IsMonotonic = false

	if err := store.InsertSeries(ctx, []SeriesRow{sumSeries, gaugeSeries}); err != nil {
		t.Fatalf("inserting series: %v", err)
	}
	sumPoint := NumberPointRow{SeriesID: sumID, StartTimeUnix: now.Add(-time.Minute), TimeUnix: now, Value: 1234, Flags: 1}
	gaugePoint := NumberPointRow{SeriesID: gaugeID, StartTimeUnix: now.Add(-time.Minute), TimeUnix: now, Value: 0.42}
	if err := store.InsertSum(ctx, []NumberPointRow{sumPoint}); err != nil {
		t.Fatalf("inserting sum points: %v", err)
	}
	if err := store.InsertGauge(ctx, []NumberPointRow{gaugePoint}); err != nil {
		t.Fatalf("inserting gauge points: %v", err)
	}

	assertCount(t, store, "SELECT count() FROM "+seriesTable, 2)
	assertCount(t, store, "SELECT count() FROM "+sumTable, 1)
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, 1)

	t.Run("series fields", func(t *testing.T) {
		var (
			got                     SeriesRow
			metricType, temporality string
			seriesIDHex             string
		)
		err := store.conn.QueryRow(ctx, `
			SELECT Day, SeriesID, hex(SeriesID), MetricName, ServiceName, MetricType, MetricUnit,
			       AggregationTemporality, IsMonotonic, ResourceAttributes, ScopeName, ScopeVersion,
			       ScopeAttributes, Attributes, MetricDescription, ResourceSchemaUrl, ScopeSchemaUrl,
			       ScopeDroppedAttrCount, UpdatedAt
			FROM `+seriesTable+` WHERE Day = $1 AND SeriesID = $2`, day, string(sumID[:]),
		).Scan(&got.Day, &got.SeriesID, &seriesIDHex, &got.MetricName, &got.ServiceName, &metricType,
			&got.MetricUnit, &temporality, &got.IsMonotonic, &got.ResourceAttributes, &got.ScopeName,
			&got.ScopeVersion, &got.ScopeAttributes, &got.Attributes, &got.MetricDescription,
			&got.ResourceSchemaURL, &got.ScopeSchemaURL, &got.ScopeDroppedAttrCount, &got.UpdatedAt)
		if err != nil {
			t.Fatalf("querying series: %v", err)
		}

		if !got.Day.Equal(day) {
			t.Errorf("Day = %v, want %v", got.Day, day)
		}
		if got.SeriesID != sumID {
			t.Errorf("SeriesID = %s, want %s", got.SeriesID, sumID)
		}
		if !strings.EqualFold(seriesIDHex, sumID.String()) {
			t.Errorf("hex(SeriesID) = %s, want %s (Go and SQL must agree)", seriesIDHex, sumID)
		}
		if metricType != "sum" || temporality != "cumulative" {
			t.Errorf("MetricType, AggregationTemporality = %q, %q, want sum, cumulative", metricType, temporality)
		}
		got.Day, got.MetricType, got.AggregationTemporality = sumSeries.Day, sumSeries.MetricType, sumSeries.AggregationTemporality
		if !got.UpdatedAt.Equal(sumSeries.UpdatedAt) {
			t.Errorf("UpdatedAt = %v, want %v", got.UpdatedAt, sumSeries.UpdatedAt)
		}
		got.UpdatedAt = sumSeries.UpdatedAt
		if !reflect.DeepEqual(got, sumSeries) {
			t.Errorf("series row mismatch:\n got %+v\nwant %+v", got, sumSeries)
		}
	})

	for _, tt := range []struct {
		table, metric, key, value string
		want                      NumberPointRow
	}{
		{sumTable, sumSeries.MetricName, "http.request.method", "GET", sumPoint},
		{gaugeTable, gaugeSeries.MetricName, "cpu", "0", gaugePoint},
	} {
		t.Run(tt.table+" lookup", func(t *testing.T) {
			var got NumberPointRow
			err := store.conn.QueryRow(ctx, `
				SELECT SeriesID, StartTimeUnix, TimeUnix, Value, Flags FROM `+tt.table+`
				WHERE TimeUnix >= $1 AND TimeUnix < $2
				  AND SeriesID IN (
				      SELECT SeriesID FROM `+seriesTable+`
				      WHERE Day = $3 AND MetricName = $4 AND Attributes[$5] = $6)`,
				now.Add(-time.Hour), now.Add(time.Hour), day, tt.metric, tt.key, tt.value,
			).Scan(&got.SeriesID, &got.StartTimeUnix, &got.TimeUnix, &got.Value, &got.Flags)
			if err != nil {
				t.Fatalf("querying point through series lookup: %v", err)
			}
			want := tt.want
			if got.SeriesID != want.SeriesID || !got.StartTimeUnix.Equal(want.StartTimeUnix) ||
				!got.TimeUnix.Equal(want.TimeUnix) || got.Value != want.Value || got.Flags != want.Flags {
				t.Errorf("point = %+v, want %+v", got, want)
			}
		})
	}
}

func TestSeriesKeepsLatestUpdate(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	id := SeriesID{42}
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	older := testSeriesRow(id, day)
	older.MetricDescription = "old description"
	older.UpdatedAt = time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC)
	newer := testSeriesRow(id, day)
	newer.MetricDescription = "new description"
	// Both versions would tie at millisecond precision.
	newer.UpdatedAt = older.UpdatedAt.Add(100 * time.Microsecond)

	// Keep both versions visible until the query-time lookup has run.
	if err := store.conn.Exec(ctx, "SYSTEM STOP MERGES "+seriesTable); err != nil {
		t.Fatalf("stopping series merges: %v", err)
	}
	// Insert out of order to verify version-based replacement.
	if err := store.InsertSeries(ctx, []SeriesRow{newer}); err != nil {
		t.Fatalf("inserting newer series row: %v", err)
	}
	if err := store.InsertSeries(ctx, []SeriesRow{older}); err != nil {
		t.Fatalf("inserting older series row: %v", err)
	}
	assertCount(t, store, "SELECT count() FROM "+seriesTable, 2)
	point := NumberPointRow{SeriesID: id, StartTimeUnix: day, TimeUnix: day.Add(time.Minute), Value: 12}
	if err := store.InsertSum(ctx, []NumberPointRow{point}); err != nil {
		t.Fatalf("inserting sum point: %v", err)
	}
	var matches uint64
	var latest string
	if err := store.conn.QueryRow(ctx, `
		SELECT count(), any(s.MetricDescription)
		FROM `+sumTable+` AS p
		ALL INNER JOIN (
			SELECT Day, SeriesID, MetricDescription FROM `+seriesTable+` FINAL WHERE Day = $1
		) AS s ON s.Day = toDate(p.TimeUnix) AND s.SeriesID = p.SeriesID
		WHERE p.TimeUnix >= $1 AND p.TimeUnix < $2`, day, day.AddDate(0, 0, 1),
	).Scan(&matches, &latest); err != nil {
		t.Fatalf("looking up series before merge: %v", err)
	}
	if matches != 1 || latest != newer.MetricDescription {
		t.Errorf("before merge got %d matches with description %q, want 1 with %q", matches, latest, newer.MetricDescription)
	}

	if err := store.conn.Exec(ctx, "SYSTEM START MERGES "+seriesTable); err != nil {
		t.Fatalf("restarting series merges: %v", err)
	}
	if err := store.conn.Exec(ctx, "OPTIMIZE TABLE "+seriesTable+" FINAL"); err != nil {
		t.Fatalf("merging series table: %v", err)
	}

	var (
		count       uint64
		description string
	)
	err := store.conn.QueryRow(ctx,
		"SELECT count(), any(MetricDescription) FROM "+seriesTable,
	).Scan(&count, &description)
	if err != nil {
		t.Fatalf("querying series: %v", err)
	}
	if count != 1 || description != "new description" {
		t.Errorf("got %d rows with description %q, want 1 row with %q", count, description, "new description")
	}
}

func TestPointsArePartitionedByUTCDay(t *testing.T) {
	store := newTestStore(t)

	// 08:30 on Jan 2 in Tokyo belongs to the Jan 1 UTC partition.
	tokyo := time.FixedZone("UTC+9", 9*60*60)
	ts := time.Date(2026, 1, 2, 8, 30, 0, 0, tokyo)
	ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{
		"session_timezone": "Asia/Tokyo",
	}))

	id := SeriesID{7}
	if err := store.InsertGauge(ctx, []NumberPointRow{{SeriesID: id, StartTimeUnix: ts, TimeUnix: ts, Value: 1}}); err != nil {
		t.Fatalf("inserting gauge point: %v", err)
	}

	var partition, hour string
	err := store.conn.QueryRow(ctx,
		"SELECT _partition_id, toString(toStartOfHour(TimeUnix)) FROM "+gaugeTable+" WHERE SeriesID = $1",
		string(id[:]),
	).Scan(&partition, &hour)
	if err != nil {
		t.Fatalf("querying partition: %v", err)
	}
	if want := "20260101"; partition != want {
		t.Errorf("partition = %s, want %s (UTC day of %v)", partition, want, ts)
	}
	if want := "2026-01-01 23:00:00"; hour != want {
		t.Errorf("toStartOfHour = %s, want %s", hour, want)
	}
}

type granuleSelection struct {
	Initial  int // granules in all parts before any pruning
	Selected int // granules left after partition and primary key pruning
}

// explainGranules requires exactly one read of the target table.
func explainGranules(t *testing.T, store *ClickHouseMetricsStore, table, query string) granuleSelection {
	t.Helper()
	ctx := context.Background()

	rows, err := store.conn.Query(ctx, "EXPLAIN json = 1, indexes = 1 "+query)
	if err != nil {
		t.Fatalf("explaining query: %v\n%s", err, query)
	}
	defer rows.Close()
	var out strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scanning explain output: %v", err)
		}
		out.WriteString(line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading explain output: %v", err)
	}

	type index struct {
		Type             string `json:"Type"`
		InitialGranules  int    `json:"Initial Granules"`
		SelectedGranules int    `json:"Selected Granules"`
	}
	type plan struct {
		NodeType    string  `json:"Node Type"`
		Description string  `json:"Description"`
		Indexes     []index `json:"Indexes"`
		Plans       []plan  `json:"Plans"`
	}
	var explained []struct {
		Plan plan `json:"Plan"`
	}
	if err := json.Unmarshal([]byte(out.String()), &explained); err != nil {
		t.Fatalf("parsing explain output: %v\n%s", err, out.String())
	}

	var reads []granuleSelection
	var walk func(p plan)
	walk = func(p plan) {
		if p.NodeType == "ReadFromMergeTree" && strings.HasSuffix(p.Description, "."+table) && len(p.Indexes) > 0 {
			// Compare the first index input with the last index output.
			reads = append(reads, granuleSelection{
				Initial:  p.Indexes[0].InitialGranules,
				Selected: p.Indexes[len(p.Indexes)-1].SelectedGranules,
			})
		}
		for _, child := range p.Plans {
			walk(child)
		}
	}
	for _, e := range explained {
		walk(e.Plan)
	}
	if len(reads) != 1 {
		t.Fatalf("expected exactly one read of %s, got %d\n%s", table, len(reads), out.String())
	}
	return reads[0]
}

func TestTimeRangeQueriesPrune(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	// Jan 1–3 UTC, 200 series reporting once per minute.
	const (
		seriesCount = 200
		days        = 3
	)
	firstDay := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sqlTime := func(t time.Time) string { return "'" + t.UTC().Format(time.DateTime) + "'" }

	err := store.conn.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (SeriesID, StartTimeUnix, TimeUnix, Value, Flags)
		SELECT MD5(toString(number %% %[2]d)),
		       toDateTime64(%[3]s, 9, 'UTC'),
		       toDateTime64(%[3]s, 9, 'UTC') + toIntervalSecond(intDiv(number, %[2]d) * 60),
		       50 + 10 * sin(number / 1000),
		       0
		FROM numbers(%[2]d * 60 * 24 * %[4]d)`,
		gaugeTable, seriesCount, sqlTime(firstDay), days))
	if err != nil {
		t.Fatalf("generating gauge points: %v", err)
	}

	// Jan 1–25, 10k series per day across 50 metrics. Only the first 200 have points.
	err = store.conn.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (Day, SeriesID, MetricName, ServiceName, MetricType, UpdatedAt)
		SELECT toDate('2026-01-25') - intDiv(number, 10000),
		       MD5(toString(number %% 10000)),
		       concat('metric.', toString(number %% 50)),
		       concat('service.', toString(number %% 7)),
		       'gauge',
		       now64(3)
		FROM numbers(10000 * 25)`, seriesTable))
	if err != nil {
		t.Fatalf("generating series rows: %v", err)
	}

	middleDay := firstDay.AddDate(0, 0, 1)
	hourStart, hourEnd := middleDay.Add(10*time.Hour), middleDay.Add(11*time.Hour)
	hourRange := fmt.Sprintf("TimeUnix >= %s AND TimeUnix < %s", sqlTime(hourStart), sqlTime(hourEnd))

	tests := map[string]struct {
		table       string
		query       string
		wantRows    uint64
		maxSelected int
	}{
		// Allow an extra granule where a time boundary falls inside an 8,192-row granule.

		// One hour contains 12k points.
		"data: time range only": {
			table:       gaugeTable,
			query:       "SELECT count() FROM " + gaugeTable + " WHERE " + hourRange,
			wantRows:    12_000,
			maxSelected: 4,
		},
		// The two series may fall in separate granules.
		"data: series and time range": {
			table:       gaugeTable,
			query:       "SELECT count() FROM " + gaugeTable + " WHERE " + hourRange + " AND SeriesID IN (MD5('7'), MD5('8'))",
			wantRows:    120,
			maxSelected: 3,
		},
		// The four active series for metric.7 can span every granule in the hour.
		"data: series lookup subquery and time range": {
			table: gaugeTable,
			query: "SELECT count() FROM " + gaugeTable + " WHERE " + hourRange + ` AND SeriesID IN (
				SELECT SeriesID FROM ` + seriesTable + ` WHERE Day = toDate(` + sqlTime(hourStart) + `) AND MetricName = 'metric.7')`,
			wantRows:    240,
			maxSelected: 4,
		},
		// One day contains 10k series.
		"series: one day": {
			table:       seriesTable,
			query:       "SELECT count() FROM " + seriesTable + " WHERE Day = toDate(" + sqlTime(hourStart) + ")",
			wantRows:    10_000,
			maxSelected: 3,
		},
		"series: one day and metric name": {
			table:       seriesTable,
			query:       "SELECT count() FROM " + seriesTable + " WHERE Day = toDate(" + sqlTime(hourStart) + ") AND MetricName = 'metric.7'",
			wantRows:    200,
			maxSelected: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := explainGranules(t, store, tt.table, tt.query)
			assertCount(t, store, tt.query, tt.wantRows)
			t.Logf("selected %d of %d granules", got.Selected, got.Initial)
			if got.Initial == 0 || got.Selected == 0 {
				t.Fatalf("query selects %d of %d granules: expected a non-empty read\n%s",
					got.Selected, got.Initial, tt.query)
			}
			if got.Selected > tt.maxSelected {
				t.Errorf("query reads %d of %d granules, want at most %d\n%s",
					got.Selected, got.Initial, tt.maxSelected, tt.query)
			}
			if got.Selected*10 > got.Initial {
				t.Errorf("query reads %d of %d granules: more than 10%% of the table", got.Selected, got.Initial)
			}
		})
	}

	logCompression(t, store, gaugeTable)
}

func logCompression(t *testing.T, store *ClickHouseMetricsStore, table string) {
	t.Helper()
	rows, err := store.conn.Query(context.Background(), `
		SELECT name, compression_codec, data_compressed_bytes, data_uncompressed_bytes
		FROM system.columns WHERE database = currentDatabase() AND table = $1`, table)
	if err != nil {
		t.Fatalf("querying column sizes: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			name, codec              string
			compressed, uncompressed uint64
		)
		if err := rows.Scan(&name, &codec, &compressed, &uncompressed); err != nil {
			t.Fatalf("scanning column sizes: %v", err)
		}
		ratio := 0.0
		if compressed > 0 {
			ratio = float64(uncompressed) / float64(compressed)
		}
		t.Logf("%s.%-13s %-28s %10d -> %9d bytes (%.1fx)", table, name, codec, uncompressed, compressed, ratio)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading column sizes: %v", err)
	}
}

func TestGRPCToClickHouse(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()

	lis := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	colmetricspb.RegisterMetricsServiceServer(grpcServer, newServer("bufconn", store, defaultSeriesCacheSize))
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("error serving server: %v", err)
		}
	}()
	defer grpcServer.Stop()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("connecting to grpc server: %v", err)
	}
	defer conn.Close()

	client := colmetricspb.NewMetricsServiceClient(conn)

	first := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	day := UTCDay(first)

	out, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: testResourceMetrics(
		gaugeMetric("e2e.gauge", numberPoint(first, 99.9, kv("cpu", intValue(0)))),
		sumMetric("e2e.sum", numberPoint(first, 7, kv("method", strValue("GET")))),
		&metricspb.Metric{Name: "e2e.histogram", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{}},
		}}},
	)})
	if err != nil {
		t.Fatalf("exporting metrics via grpc: %v", err)
	}
	if got := out.GetPartialSuccess().GetRejectedDataPoints(); got != 1 {
		t.Errorf("rejected %d data points, want the 1 histogram point", got)
	}

	if _, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: testResourceMetrics(
		gaugeMetric("e2e.gauge", numberPoint(second, 42, kv("cpu", intValue(0)))),
	)}); err != nil {
		t.Fatalf("exporting second gauge point via grpc: %v", err)
	}
	// Omit FINAL so any unmerged duplicates remain visible.
	assertCount(t, store, "SELECT count() FROM "+seriesTable, 2)

	// FINAL prevents duplicate joins after restarts or metadata changes.
	rows, err := store.conn.Query(ctx, `
		SELECT s.ServiceName, s.MetricName, s.Attributes['cpu'], g.Value
		FROM `+gaugeTable+` AS g
		INNER JOIN (
			SELECT Day, SeriesID, ServiceName, MetricName, Attributes
			FROM `+seriesTable+` FINAL WHERE Day = $1
		) AS s ON s.SeriesID = g.SeriesID AND s.Day = toDate(g.TimeUnix)
		WHERE g.TimeUnix >= $2 AND g.TimeUnix < $3 AND s.MetricName = 'e2e.gauge'
		ORDER BY g.TimeUnix`, day, first, second.Add(time.Minute))
	if err != nil {
		t.Fatalf("querying gauge points: %v", err)
	}
	defer rows.Close()
	var values []float64
	for rows.Next() {
		var service, metric, cpu string
		var value float64
		if err := rows.Scan(&service, &metric, &cpu, &value); err != nil {
			t.Fatalf("scanning gauge point: %v", err)
		}
		if service != "checkout" || cpu != "0" {
			t.Errorf("gauge point joined to service %q, cpu %q; want checkout, 0", service, cpu)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading gauge points: %v", err)
	}
	if !reflect.DeepEqual(values, []float64{99.9, 42}) {
		t.Errorf("gauge values = %v, want [99.9 42]", values)
	}

	var sum float64
	if err := store.conn.QueryRow(ctx, `
		SELECT Value FROM `+sumTable+`
		WHERE TimeUnix >= $1 AND TimeUnix < $2 AND SeriesID IN (
			SELECT SeriesID FROM `+seriesTable+`
			WHERE Day = $3 AND MetricName = 'e2e.sum' AND Attributes['method'] = 'GET')`,
		first, second, day,
	).Scan(&sum); err != nil {
		t.Fatalf("querying sum point: %v", err)
	}
	if sum != 7 {
		t.Errorf("sum value = %v, want 7", sum)
	}
}

func TestConnectionInsertSettings(t *testing.T) {
	store := newTestStore(t)
	var async, wait bool
	if err := store.conn.QueryRow(t.Context(),
		`SELECT getSetting('async_insert'), getSetting('wait_for_async_insert')`).Scan(&async, &wait); err != nil {
		t.Fatalf("reading settings: %v", err)
	}
	if !async || !wait {
		t.Errorf("async_insert=%t wait_for_async_insert=%t, want both true", async, wait)
	}
	if mode := deduplicateInsertMode(t, store.conn); mode != "enable" {
		t.Errorf("deduplicate_insert = %q, want enable", mode)
	}
}

func deduplicateInsertMode(t *testing.T, conn driver.Conn) string {
	t.Helper()
	var mode string
	if err := conn.QueryRow(t.Context(), "SELECT toString(getSetting('deduplicate_insert'))").Scan(&mode); err != nil {
		t.Fatalf("reading deduplicate_insert: %v", err)
	}
	return mode
}

func userWithProfile(t *testing.T, store *ClickHouseMetricsStore, profileSettings string) ClickHouseConfig {
	t.Helper()
	var database string
	if err := store.conn.QueryRow(t.Context(), "SELECT currentDatabase()").Scan(&database); err != nil {
		t.Fatalf("reading database: %v", err)
	}
	user, profile := database+"_user", database+"_profile"
	adminExec(t, fmt.Sprintf("CREATE SETTINGS PROFILE OR REPLACE %s SETTINGS %s", profile, profileSettings))
	adminExec(t, fmt.Sprintf("CREATE USER OR REPLACE %s IDENTIFIED BY 'test' SETTINGS PROFILE '%s'", user, profile))
	adminExec(t, fmt.Sprintf("GRANT ALL ON %s.* TO %s", database, user))
	t.Cleanup(func() {
		adminExec(t, "DROP USER IF EXISTS "+user)
		adminExec(t, "DROP SETTINGS PROFILE IF EXISTS "+profile)
	})
	cfg := testClickHouseConfig(database)
	cfg.Username, cfg.Password = user, "test"
	return cfg
}

func TestRetryDeduplicationOverridesProfile(t *testing.T) {
	admin := newTestStore(t)
	cfg := userWithProfile(t, admin, "deduplicate_insert = 'disable'")

	// Verify the profile takes effect without the store's overrides.
	plain, err := clickhouse.Open(&clickhouse.Options{Addr: []string{cfg.Addr},
		Auth: clickhouse.Auth{Database: cfg.Database, Username: cfg.Username, Password: cfg.Password}})
	if err != nil {
		t.Fatalf("opening plain connection: %v", err)
	}
	defer plain.Close()
	if mode := deduplicateInsertMode(t, plain); mode != "disable" {
		t.Fatalf("profile not applied: deduplicate_insert = %q on a plain connection", mode)
	}

	store, err := NewClickHouseMetricsStore(t.Context(), cfg)
	if err != nil {
		t.Fatalf("connecting as profile user: %v", err)
	}
	defer store.Close()
	if mode := deduplicateInsertMode(t, store.conn); mode != "enable" {
		t.Fatalf("store connection: deduplicate_insert = %q, want enable", mode)
	}

	server := newServer("test", &failOnceStore{ClickHouseMetricsStore: store}, defaultSeriesCacheSize)
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	request := exportRequest(gaugeMetric("g", numberPoint(ts, 1)), sumMetric("s", numberPoint(ts, 5)))
	if _, err := server.Export(t.Context(), request); status.Code(err) != codes.Unavailable {
		t.Fatalf("first attempt: error = %v, want code Unavailable", err)
	}
	if _, err := server.Export(t.Context(), request); err != nil {
		t.Fatalf("retry: %v", err)
	}
	assertCount(t, admin, "SELECT count() FROM "+gaugeTable, 1)
	assertCount(t, admin, "SELECT count() FROM "+sumTable, 1)
}

func TestLockedDeduplicationFailsStartup(t *testing.T) {
	admin := newTestStore(t)
	cfg := userWithProfile(t, admin, "deduplicate_insert = 'disable' CONST")

	store, err := openMetricsStore(t.Context(), cfg)
	if err == nil {
		defer store.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "deduplicate_insert") {
		t.Fatalf("startup error = %v, want a failure naming deduplicate_insert", err)
	}
	t.Logf("startup error: %v", err)
}

func TestConcurrentExportsShareFlushes(t *testing.T) {
	store := newTestStore(t)
	server := newServer("test", store, defaultSeriesCacheSize)
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	const exports = 8
	requests := make([]*colmetricspb.ExportMetricsServiceRequest, exports)
	for i := range requests {
		requests[i] = exportRequest(gaugeMetric(fmt.Sprintf("g%d", i), numberPoint(ts, float64(i))))
	}
	// Use server time to exclude log entries from earlier runs.
	var started time.Time
	if err := store.conn.QueryRow(t.Context(), "SELECT now64(6)").Scan(&started); err != nil {
		t.Fatalf("reading server time: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, request := range requests {
		wg.Go(func() {
			<-start
			if _, err := server.Export(t.Context(), request); err != nil {
				t.Errorf("Export: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, exports)

	if err := store.conn.Exec(t.Context(), "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flushing logs: %v", err)
	}
	var inserts, flushes uint64
	if err := store.conn.QueryRow(t.Context(), `
		SELECT count(), uniqExact(flush_query_id) FROM system.asynchronous_insert_log
		WHERE database = currentDatabase() AND table = $1 AND status = 'Ok'
			AND event_time_microseconds >= $2`, gaugeTable, started,
	).Scan(&inserts, &flushes); err != nil {
		t.Fatalf("querying asynchronous_insert_log: %v", err)
	}
	t.Logf("%d gauge inserts in %d flushes", inserts, flushes)
	if inserts != exports {
		t.Errorf("%d async gauge inserts, want %d: inserts must use the async path", inserts, exports)
	}
	if flushes >= inserts {
		t.Errorf("%d flushes for %d concurrent inserts, want the server to combine them", flushes, inserts)
	}

	// Retry every request to cover inserts that shared a flush.
	for i, request := range requests {
		if _, err := server.Export(t.Context(), request); err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
	}
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, exports)
	assertCount(t, store, "SELECT uniqExact(SeriesID) FROM "+gaugeTable, exports)
}

// heldSeriesStore can delay or drop an acknowledgement after a real insert.
type heldSeriesStore struct {
	*ClickHouseMetricsStore
	mu    sync.Mutex
	holds map[string]*seriesHold // by MetricDescription, used once
}

type seriesHold struct {
	stored  chan struct{} // closed once the rows are in ClickHouse
	release chan struct{} // close to let the confirmation through
	err     error         // returned instead of success, e.g. a lost acknowledgement
}

func (s *heldSeriesStore) hold(description string, err error) *seriesHold {
	h := &seriesHold{stored: make(chan struct{}), release: make(chan struct{}), err: err}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.holds == nil {
		s.holds = map[string]*seriesHold{}
	}
	s.holds[description] = h
	return h
}

func (s *heldSeriesStore) InsertSeries(ctx context.Context, rows []SeriesRow) error {
	err := s.ClickHouseMetricsStore.InsertSeries(ctx, rows)
	s.mu.Lock()
	h := s.holds[rows[0].MetricDescription]
	delete(s.holds, rows[0].MetricDescription)
	s.mu.Unlock()
	if h == nil {
		return err
	}
	close(h.stored)
	<-h.release
	return errors.Join(err, h.err)
}

// The highest version must win regardless of acknowledgement order.
func TestSeriesCacheFollowsStoredRow(t *testing.T) {
	type step struct {
		export  string // description to export
		hold    bool   // hold this export's series confirmation until released
		fail    bool   // with hold: report a lost acknowledgement on release
		release string // release the held export with this description and wait for it
	}
	tests := map[string]struct {
		steps []step
		want  string // description of the latest export
	}{
		// A late confirmation of A must leave B cached.
		"confirmations reversed": {
			[]step{{export: "A", hold: true}, {export: "B"}, {release: "A"}, {export: "A"}}, "A",
		},
		// Check immediately after releasing B so a later export cannot repair a skipped A.
		"cached, pending change, newer export": {
			[]step{{export: "A"}, {export: "B", hold: true}, {export: "A"}, {release: "B"}}, "A",
		},
		// ClickHouse stored B despite the error, so the final A must be written.
		"lost acknowledgement": {
			[]step{{export: "A", hold: true}, {export: "B", hold: true, fail: true}, {release: "B"}, {release: "A"}, {export: "A"}}, "A",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			store := &heldSeriesStore{ClickHouseMetricsStore: newTestStore(t)}
			server := newServer("test", store, defaultSeriesCacheSize)
			ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
			export := func(description string) error {
				metric := gaugeMetric("g", numberPoint(ts, 1))
				metric.Description = description
				_, err := server.Export(t.Context(), exportRequest(metric))
				return err
			}

			type pending struct {
				hold *seriesHold
				done chan error
			}
			held := map[string]pending{}
			for _, s := range tt.steps {
				switch {
				case s.release != "":
					p := held[s.release]
					close(p.hold.release)
					err := <-p.done
					if (err != nil) != (p.hold.err != nil) {
						t.Fatalf("held export: error = %v", err)
					}
				case s.hold:
					var lost error
					if s.fail {
						lost = errors.New("acknowledgement lost")
					}
					p := pending{hold: store.hold(s.export, lost), done: make(chan error, 1)}
					go func() { p.done <- export(s.export) }()
					<-p.hold.stored // its UpdatedAt is older than every later export's
					held[s.export] = p
				default:
					if err := export(s.export); err != nil {
						t.Fatalf("export %s: %v", s.export, err)
					}
				}
			}

			var description string
			if err := store.conn.QueryRow(t.Context(),
				"SELECT MetricDescription FROM "+seriesTable+" FINAL WHERE MetricName = 'g'").Scan(&description); err != nil {
				t.Fatalf("reading series: %v", err)
			}
			if description != tt.want {
				t.Errorf("kept description = %q, want %q from the latest export", description, tt.want)
			}
		})
	}
}

type failOnceStore struct {
	*ClickHouseMetricsStore
	sumFailed bool
}

func (s *failOnceStore) InsertSum(ctx context.Context, rows []NumberPointRow) error {
	if !s.sumFailed {
		s.sumFailed = true
		return errors.New("injected sum insert failure")
	}
	return s.ClickHouseMetricsStore.InsertSum(ctx, rows)
}

// Retrying the whole export must not duplicate the successful gauge insert.
func TestExportRetryAfterPartialWrite(t *testing.T) {
	store := newTestStore(t)
	server := newServer("test", &failOnceStore{ClickHouseMetricsStore: store}, defaultSeriesCacheSize)
	ts := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	request := exportRequest(
		gaugeMetric("g", numberPoint(ts, 1), numberPoint(ts.Add(time.Minute), 2)),
		sumMetric("s", numberPoint(ts, 5)),
	)

	if _, err := server.Export(t.Context(), request); status.Code(err) != codes.Unavailable {
		t.Fatalf("first attempt: error = %v, want code Unavailable", err)
	}
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, 2)
	assertCount(t, store, "SELECT count() FROM "+sumTable, 0)

	if _, err := server.Export(t.Context(), request); err != nil {
		t.Fatalf("retry: %v", err)
	}
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, 2)
	assertCount(t, store, "SELECT count() FROM "+sumTable, 1)

	// A different value at the same timestamp is a distinct observation.
	if _, err := server.Export(t.Context(), exportRequest(gaugeMetric("g", numberPoint(ts, 3)))); err != nil {
		t.Fatalf("export with a different value: %v", err)
	}
	assertCount(t, store, "SELECT count() FROM "+gaugeTable, 3)
}
