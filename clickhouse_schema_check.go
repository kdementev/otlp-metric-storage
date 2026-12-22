package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
)

// Schema checks allow different codecs, TTLs and extra columns.
type tableDefinition struct {
	name                string
	engine              string // includes engine arguments
	partitionKey        string
	sortingKey          string
	columns             map[string]string // column name to ClickHouse type
	deduplicationWindow uint64
}

// expectedTables is independent of the DDL so an accidental schema change fails
// validation. It checks type-specific columns only for metrics we write.
func expectedTables() []tableDefinition {
	tables := []tableDefinition{{
		name:         seriesTable,
		engine:       "ReplacingMergeTree(UpdatedAt)",
		partitionKey: "toYYYYMM(Day)",
		sortingKey:   "Day, MetricName, ServiceName, SeriesID",
		columns: map[string]string{
			"Day":                    "Date",
			"SeriesID":               "FixedString(16)",
			"MetricName":             "LowCardinality(String)",
			"ServiceName":            "LowCardinality(String)",
			"MetricType":             "Enum8('gauge' = 1, 'sum' = 2, 'histogram' = 3, 'exponential_histogram' = 4, 'summary' = 5)",
			"MetricUnit":             "LowCardinality(String)",
			"AggregationTemporality": "Enum8('unspecified' = 0, 'delta' = 1, 'cumulative' = 2)",
			"IsMonotonic":            "Bool",
			"ResourceAttributes":     "Map(LowCardinality(String), String)",
			"ScopeName":              "LowCardinality(String)",
			"ScopeVersion":           "LowCardinality(String)",
			"ScopeAttributes":        "Map(LowCardinality(String), String)",
			"Attributes":             "Map(LowCardinality(String), String)",
			"MetricDescription":      "String",
			"ResourceSchemaUrl":      "LowCardinality(String)",
			"ScopeSchemaUrl":         "LowCardinality(String)",
			"ScopeDroppedAttrCount":  "UInt32",
			"UpdatedAt":              "DateTime64(9, 'UTC')",
		},
	}}
	for _, name := range []string{gaugeTable, sumTable, histogramTable, exponentialHistogramTable, summaryTable} {
		columns := map[string]string{
			"SeriesID":      "FixedString(16)",
			"StartTimeUnix": "DateTime64(9, 'UTC')",
			"TimeUnix":      "DateTime64(9, 'UTC')",
			"Flags":         "UInt32",
		}
		if name == gaugeTable || name == sumTable {
			columns["Value"] = "Float64"
		}
		tables = append(tables, tableDefinition{
			name:                name,
			engine:              "MergeTree",
			partitionKey:        "toDate(TimeUnix)",
			sortingKey:          "toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix)",
			columns:             columns,
			deduplicationWindow: pointDeduplicationWindow,
		})
	}
	return tables
}

// CheckSchema catches incompatible tables that CREATE IF NOT EXISTS leaves unchanged.
func (s *ClickHouseMetricsStore) CheckSchema(ctx context.Context) error {
	var problems []error
	for _, want := range expectedTables() {
		got, err := s.readTableDefinition(ctx, want.name)
		if err != nil {
			return fmt.Errorf("reading definition of table %s: %w", want.name, err)
		}
		for _, difference := range want.differences(got) {
			problems = append(problems, fmt.Errorf("table %s: %s", want.name, difference))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("existing tables are incompatible; migrate them or use an empty database:\n%w",
			errors.Join(problems...))
	}
	return nil
}

func (want tableDefinition) differences(got tableDefinition) []string {
	var differences []string
	compare := func(what, got, want string) {
		if got != want {
			differences = append(differences, fmt.Sprintf("%s is %q, want %q", what, got, want))
		}
	}
	compare("engine", got.engine, want.engine)
	compare("partition key", got.partitionKey, want.partitionKey)
	compare("sorting key", got.sortingKey, want.sortingKey)
	for _, column := range slices.Sorted(maps.Keys(want.columns)) {
		if gotType, ok := got.columns[column]; ok {
			compare("type of column "+column, gotType, want.columns[column])
		} else {
			differences = append(differences, fmt.Sprintf("column %s %s is missing or not insertable", column, want.columns[column]))
		}
	}
	if got.engine == want.engine && got.deduplicationWindow < want.deduplicationWindow {
		differences = append(differences, fmt.Sprintf("non_replicated_deduplication_window is %d, want at least %d",
			got.deduplicationWindow, want.deduplicationWindow))
	}
	return differences
}

func (s *ClickHouseMetricsStore) readTableDefinition(ctx context.Context, table string) (tableDefinition, error) {
	definition := tableDefinition{name: table, columns: map[string]string{}}
	var engineFull string
	if err := s.conn.QueryRow(ctx, `
		SELECT engine, engine_full, partition_key, sorting_key FROM system.tables
		WHERE database = currentDatabase() AND name = $1`, table,
	).Scan(&definition.engine, &engineFull, &definition.partitionKey, &definition.sortingKey); err != nil {
		return tableDefinition{}, err
	}
	// Only engine_full includes the ReplacingMergeTree version column.
	if engine := engineWithArguments.FindString(engineFull); engine != "" {
		definition.engine = engine
	}
	definition.deduplicationWindow = deduplicationWindow(engineFull)

	rows, err := s.conn.Query(ctx, `
		SELECT name, type FROM system.columns
		WHERE database = currentDatabase() AND table = $1 AND default_kind IN ('', 'DEFAULT')`, table)
	if err != nil {
		return tableDefinition{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, columnType string
		if err := rows.Scan(&name, &columnType); err != nil {
			return tableDefinition{}, err
		}
		definition.columns[name] = columnType
	}
	return definition, rows.Err()
}

var (
	engineWithArguments        = regexp.MustCompile(`^\w+(\([^)]*\))?`)
	deduplicationWindowSetting = regexp.MustCompile(`\bnon_replicated_deduplication_window = (\d+)`)
)

// deduplicationWindow returns 0, meaning disabled, if the window is missing or
// unreadable.
func deduplicationWindow(engineFull string) uint64 {
	match := deduplicationWindowSetting.FindStringSubmatch(engineFull)
	if match == nil {
		return 0
	}
	window, err := strconv.ParseUint(match[1], 10, 64)
	if err != nil {
		return 0
	}
	return window
}
