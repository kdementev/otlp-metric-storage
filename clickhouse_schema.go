package main

import "strconv"

const (
	seriesTable               = "otel_metrics_series"
	gaugeTable                = "otel_metrics_gauge"
	sumTable                  = "otel_metrics_sum"
	histogramTable            = "otel_metrics_histogram"
	exponentialHistogramTable = "otel_metrics_exponential_histogram"
	summaryTable              = "otel_metrics_summary"
)

// Each async insert counts separately toward the window, even in a
// shared flush. At 1,000 inserts/s, 10,000 entries cover about 10 s.
const pointDeduplicationWindow = 10000

// Keep SeriesID in ORDER BY so distinct series never merge. Exclude descriptive
// fields so ReplacingMergeTree can replace older metadata for the same day.
const seriesTableDDL = `
CREATE TABLE IF NOT EXISTS ` + seriesTable + ` (
    Day                    Date CODEC(ZSTD(1)),
    SeriesID               FixedString(16) CODEC(ZSTD(1)),
    MetricName             LowCardinality(String) CODEC(ZSTD(1)),
    ServiceName            LowCardinality(String) CODEC(ZSTD(1)),
    MetricType             Enum8('gauge' = 1, 'sum' = 2, 'histogram' = 3, 'exponential_histogram' = 4, 'summary' = 5) CODEC(ZSTD(1)),
    MetricUnit             LowCardinality(String) CODEC(ZSTD(1)),
    AggregationTemporality Enum8('unspecified' = 0, 'delta' = 1, 'cumulative' = 2) CODEC(ZSTD(1)),
    IsMonotonic            Bool CODEC(ZSTD(1)),
    ResourceAttributes     Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ScopeName              LowCardinality(String) CODEC(ZSTD(1)),
    ScopeVersion           LowCardinality(String) CODEC(ZSTD(1)),
    ScopeAttributes        Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    Attributes             Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    MetricDescription      String CODEC(ZSTD(1)),
    ResourceSchemaUrl      LowCardinality(String) CODEC(ZSTD(1)),
    ScopeSchemaUrl         LowCardinality(String) CODEC(ZSTD(1)),
    ScopeDroppedAttrCount  UInt32 CODEC(ZSTD(1)),
    -- Preserve nanosecond versions. Ties let a late insert overwrite a newer row.
    UpdatedAt              DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1))
) ENGINE = ReplacingMergeTree(UpdatedAt)
PARTITION BY toYYYYMM(Day)
ORDER BY (Day, MetricName, ServiceName, SeriesID)
`

const pointTableCommonColumns = `
    SeriesID      FixedString(16) CODEC(ZSTD(1)),
    StartTimeUnix DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1)),
    TimeUnix      DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1)),`

const pointTableFlagsColumn = `
    Flags         UInt32 CODEC(ZSTD(1))`

// Using bare TimeUnix as the final sorting key disables hourly pruning
// for time-only queries in ClickHouse 26.2.
var pointTableSettings = `
) ENGINE = MergeTree
PARTITION BY toDate(TimeUnix)
ORDER BY (toStartOfHour(TimeUnix), SeriesID, toUnixTimestamp64Nano(TimeUnix))
SETTINGS non_replicated_deduplication_window = ` + strconv.Itoa(pointDeduplicationWindow) + `
`

const numberPointColumns = `
    Value         Float64 CODEC(Delta(8), ZSTD(1)),`

const histogramPointColumns = `
    Count          UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum            Float64 CODEC(ZSTD(1)),
    BucketCounts   Array(UInt64) CODEC(ZSTD(1)),
    ExplicitBounds Array(Float64) CODEC(ZSTD(1)),
    Min            Float64 CODEC(ZSTD(1)),
    Max            Float64 CODEC(ZSTD(1)),`

const exponentialHistogramPointColumns = `
    Count                UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum                  Float64 CODEC(ZSTD(1)),
    Scale                Int32 CODEC(ZSTD(1)),
    ZeroCount            UInt64 CODEC(ZSTD(1)),
    PositiveOffset       Int32 CODEC(ZSTD(1)),
    PositiveBucketCounts Array(UInt64) CODEC(ZSTD(1)),
    NegativeOffset       Int32 CODEC(ZSTD(1)),
    NegativeBucketCounts Array(UInt64) CODEC(ZSTD(1)),
    Min                  Float64 CODEC(ZSTD(1)),
    Max                  Float64 CODEC(ZSTD(1)),`

const summaryPointColumns = `
    Count            UInt64 CODEC(Delta(8), ZSTD(1)),
    Sum              Float64 CODEC(ZSTD(1)),
    ValueAtQuantiles Nested(
        Quantile Float64,
        Value    Float64
    ) CODEC(ZSTD(1)),`

func pointTableDDL(table, valueColumns string) string {
	return "\nCREATE TABLE IF NOT EXISTS " + table + " (" +
		pointTableCommonColumns + valueColumns + pointTableFlagsColumn +
		pointTableSettings
}

func schemaDDL() []string {
	return []string{
		seriesTableDDL,
		pointTableDDL(gaugeTable, numberPointColumns),
		pointTableDDL(sumTable, numberPointColumns),
		pointTableDDL(histogramTable, histogramPointColumns),
		pointTableDDL(exponentialHistogramTable, exponentialHistogramPointColumns),
		pointTableDDL(summaryTable, summaryPointColumns),
	}
}
