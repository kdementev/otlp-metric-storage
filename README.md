# OTLP Metric Storage

A Go service that receives OpenTelemetry metrics over OTLP/gRPC and stores them in ClickHouse. Points in the same
series share one logical metadata row per UTC day.

This is a solution to the take-home assignment in [ASSIGNMENT.md](ASSIGNMENT.md).

The service stores **gauges and sums**. It reports histogram, exponential histogram and summary points as rejected
in the OTLP response.

## Quick start

You need Docker with Compose. Ports 4317 and 9000 must be free.

Build the service and start it with ClickHouse. It creates its tables and listens on `localhost:4317`.

```shell
docker compose up --build --detach --wait
```

Send 20 gauge points with OpenTelemetry's load generator.

```shell
docker compose run --rm telemetrygen
```

Open the ClickHouse SQL prompt.

```shell
docker compose exec clickhouse clickhouse-client
```

Run this check within 15 minutes. On a fresh database, expect **20 points, 1 series and 1 metadata row**.
If the run crosses midnight UTC, the same series has two daily metadata rows.

```sql
WITH now64(9, 'UTC') AS finish, finish - INTERVAL 15 MINUTE AS start
SELECT count() AS Points, uniqExact(SeriesID) AS Series,
       (SELECT count() FROM otel_metrics_series FINAL
        WHERE Day BETWEEN toDate(start) AND toDate(finish)) AS MetadataRows
FROM otel_metrics_gauge
WHERE TimeUnix >= start AND TimeUnix < finish
```

Try the [example queries](#example-queries) to see the points with their metadata. `docker compose logs server` shows
the service's own logs, metrics and traces.

To clean up, exit the SQL prompt, then remove the containers and the stored data.

```shell
docker compose down --volumes
```

### Running from source

With Go 1.26 or later, you can run the service directly and use Compose only for ClickHouse. Stop the `server`
container first if it is running, since both use port 4317.

```shell
docker compose up --detach --wait clickhouse
CLICKHOUSE_PASSWORD=test go run .
```

In another terminal, send points to it from the host. The Compose `telemetrygen` service would start the `server`
container and conflict on port 4317.

```shell
go run github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@v0.167.0 metrics \
  --otlp-insecure --otlp-endpoint localhost:4317 --metric-type Gauge --metrics 20 --rate 10 --service checkout
```

Stop the service with Ctrl+C.

## Configuration

Set the ClickHouse password through `CLICKHOUSE_PASSWORD`. The remaining settings are command-line flags.

| Flag                     | Default          | Purpose                                                                      |
|--------------------------|------------------|------------------------------------------------------------------------------|
| `-listenAddr`            | `localhost:4317` | gRPC listen address                                                          |
| `-clickhouseAddr`        | `localhost:9000` | ClickHouse native protocol address                                           |
| `-clickhouseDatabase`    | `default`        | Database, which must already exist                                           |
| `-clickhouseUser`        | `default`        | ClickHouse user                                                              |
| `-maxConcurrentExports`  | `128`            | Concurrent exports, each using up to two ClickHouse connections              |
| `-maxReceiveMessageSize` | `16777216`       | Largest accepted request in bytes                                            |
| `-seriesCacheSize`       | `1048576`        | Series per generation (about 160 MiB for two full generations by default)     |
| `-shutdownTimeout`       | `20s`            | Time for exports in progress to finish on shutdown before they are canceled  |
| `-logLevel`              | `INFO`           | Lowest severity to log; `DEBUG` adds one record per export                   |
| `-healthCheck`           | `false`          | Check the server running at `-listenAddr`, then exit with 0 if it is healthy |

## Data model

Join each point to its metadata on `SeriesID` and `Day = toDate(TimeUnix)`. The day comes from the observation
timestamp in UTC, even when a point arrives late.

```text
                    otel_metrics_series
                   Day, SeriesID, UpdatedAt
             MetricName, ServiceName, MetricUnit, ...
        ResourceAttributes, ScopeAttributes, Attributes
                              │
               ┌──────────────┴──────────────┐
       otel_metrics_gauge             otel_metrics_sum
       SeriesID, TimeUnix             SeriesID, TimeUnix
       StartTimeUnix                  StartTimeUnix
       Value, Flags                   Value, Flags
```

**Series identity.** Each instance computes the same 128-bit XXH3 hash from resource and scope attributes, scope name
and version, metric name, type, unit, temporality, monotonicity and point attributes. Changing a resource attribute
starts a new series. Attribute types matter for hashing, so `200` and `"200"` yield different IDs even though both
values are stored as strings.

**Metadata updates.** A description, schema URL or scope dropped-attribute count can change without changing the ID.
`ReplacingMergeTree(UpdatedAt)` keeps the highest version during merges. Use `FINAL` when joining to avoid duplicate
matches before a merge.

## Time-range query pruning

Point tables use daily UTC partitions and sort by hour, then series. A time filter alone can skip other days and
unrelated hours. The lookup table uses monthly partitions and sorts by day. ClickHouse reads groups of rows called
granules, so a read can include rows just outside the requested range.

On ClickHouse 26.2, a one-hour time filter skipped **96.3% of the gauge granules** in
[TestTimeRangeQueriesPrune](integration_test.go). The test generated 864,000 gauge points for 200 series over
three days. The metadata table held 10,000 series per day over 25 days.

| Query | Granules selected | Granules skipped |
|---|---:|---:|
| Gauge points for one hour, time filter only | 4 / 108 | 96.3% |
| Gauge points for the same hour, two series | 3 / 108 | 97.2% |
| Series metadata for one day | 2 / 31 | 93.5% |

The test uses `EXPLAIN json = 1, indexes = 1` to count selected granules. Results depend on data distribution and
part sizes. To reproduce them, run the test with Docker running.

```shell
go test -tags integration -run '^TestTimeRangeQueriesPrune$' -count=1 -v .
```

## Example queries

**Latest gauges.** Filter points by time alone and limit the lookup to the same UTC days.

```sql
WITH now64(9, 'UTC') AS finish, finish - INTERVAL 15 MINUTE AS start
SELECT p.TimeUnix, s.ServiceName, s.MetricName, s.Attributes, p.Value
FROM otel_metrics_gauge AS p
INNER JOIN
(
    SELECT Day, SeriesID, ServiceName, MetricName, Attributes
    FROM otel_metrics_series FINAL
    WHERE Day BETWEEN toDate(start) AND toDate(finish)
) AS s ON s.SeriesID = p.SeriesID AND s.Day = toDate(p.TimeUnix)
WHERE p.TimeUnix >= start AND p.TimeUnix < finish
ORDER BY p.TimeUnix DESC
LIMIT 10
```

**Minute averages.** The `IN` filter lets ClickHouse use the series portion of the sorting key. The flags filter
excludes missing-value markers. After the quick start, the `Points` column should sum to 20.

```sql
WITH now64(9, 'UTC') AS finish, finish - INTERVAL 1 HOUR AS start, selected AS
(
    SELECT Day, SeriesID, ServiceName
    FROM otel_metrics_series FINAL
    WHERE Day BETWEEN toDate(start) AND toDate(finish)
      AND MetricName = 'gen'
      AND MetricType = 'gauge'
      AND ResourceAttributes['service.name'] = 'checkout'
)
SELECT toStartOfMinute(p.TimeUnix) AS Minute, s.ServiceName, avg(p.Value) AS Average, count() AS Points
FROM otel_metrics_gauge AS p
INNER JOIN selected AS s ON s.SeriesID = p.SeriesID AND s.Day = toDate(p.TimeUnix)
WHERE p.TimeUnix >= start AND p.TimeUnix < finish
  AND p.SeriesID IN (SELECT SeriesID FROM selected)
  AND bitAnd(p.Flags, 1) = 0
GROUP BY Minute, s.ServiceName
ORDER BY Minute
```

**Metric catalogue.** Count distinct series registered yesterday or today. Metadata can exist even if a point insert
failed. For exact activity, count series in the point tables.

```sql
SELECT MetricName, MetricType, MetricUnit, uniqExact(SeriesID) AS Series
FROM otel_metrics_series
WHERE Day >= toDate(now('UTC') - INTERVAL 1 DAY) AND Day <= toDate(now('UTC'))
GROUP BY MetricName, MetricType, MetricUnit
ORDER BY Series DESC
```

`SeriesID` is binary. Use `lower(hex(SeriesID))` to print it.

## Ingestion and delivery guarantees

- **Startup.** The service creates missing tables and rejects incompatible engines, keys, required columns or
  deduplication windows. It leaves existing tables unchanged.
- **Validation.** OTLP `PartialSuccess` reports rejected points and reasons. Points require a valid timestamp and
  value, and sums require a valid temporality. The service stores `NaN` for points flagged `NO_RECORDED_VALUE`,
  even when the value is absent.
- **Series cache.** Each instance usually skips unchanged metadata for the day. Restarts, evictions, failed writes
  and overlapping exports can cause rewrites.
- **Acknowledgement.** The service confirms series writes first, then writes gauges and sums concurrently. It waits
  for ClickHouse to flush all accepted points before replying. A crash can leave a partially stored export.
- **Retries.** Each point table deduplicates identical inserts within its configured window. A retry outside that
  window can duplicate points.
- **Overload and errors.** Calls can wait for a stream on a busy connection. Exceeding the process-wide limit or
  encountering a storage failure returns `UNAVAILABLE`, which clients can retry. Cancellation returns `CANCELLED`
  and a missed deadline returns `DEADLINE_EXCEEDED`.
- **Health checks.** The standard `grpc.health.v1.Health/Check` call works as a Kubernetes gRPC probe. It reports
  whether the service accepts calls, not whether ClickHouse is available, and does not count towards the export limit.
- **Shutdown.** SIGINT or SIGTERM stops new exports and waits for those in progress. After `-shutdownTimeout` the
  service cancels any that remain, then closes its ClickHouse connections.

## Monitoring the service

The OpenTelemetry SDK writes the service's own logs, metrics and traces to standard output. Metrics are written every
10 seconds and on shutdown.

| Metric | Attributes | Use |
|---|---|---|
| `com.dash0.homeexercise.data_points.received` | | Points in processed exports |
| `com.dash0.homeexercise.data_points.stored` | `db.collection.name` | Points confirmed by ClickHouse |
| `com.dash0.homeexercise.data_points.rejected` | `reason` | Points found invalid or unsupported |
| `com.dash0.homeexercise.series_cache.lookups` | `result` (`hit`, `miss`) | Each miss attempts a metadata write |
| `com.dash0.homeexercise.exports.refused` | | Exports over `-maxConcurrentExports` |
| `db.client.operation.duration` | `db.collection.name`, `error.type` | Insert latency and failures per table |
| `rpc.server.call.duration` | `rpc.status_code` | Export latency and outcome seen by clients |

Counters cover every attempt. A retry counts its points again as received, rejected or stored, even when ClickHouse
drops the duplicates. A failed export also counts its rejected points, although the client gets no `PartialSuccess`.

Received points that are neither stored nor rejected are either still being written or belong to a failed export, so a
small gap is normal under load. To find failures, use `db.client.operation.duration` with `error.type` set. For errors
from ClickHouse itself, that is the ClickHouse error code. The log record `Storing metrics failed` has the cause, and a
`series_id` if a single series caused the whole failure.

## Design decisions

| Decision | Trade-off |
|---|---|
| One metadata table | Repeating some resource and scope attributes keeps lookups to one join. |
| 128-bit series hash | Each point carries a 16-byte reference. Writers need no ID allocation, and collisions are less likely than with 64 bits. |
| Daily series rows | Repeating metadata across days lets time filters use the primary key. |
| Hour before series in the point key | Time-only queries can skip hours. A single-series query may still read other series in each hour. |
| ClickHouse batching | With `async_insert`, concurrent inserts can share a flush while retaining per-insert deduplication. Each write waits for that flush, typically 50–200 ms. |

## Known limitations

- **Metric coverage.** Histogram, exponential histogram and summary tables exist but receive no writes. Exemplars are ignored.
- **Numeric precision.** Gauge and sum values use `Float64`. Integers with magnitude above 2⁵³ can lose precision.
- **Retention.** There is no automatic expiry. Keep monthly metadata partitions until all referencing daily point
  partitions have expired or been removed.
- **Deployment.** Tested on single-node ClickHouse 26.2. Startup rejects replicated and shared engines, including those
  used by ClickHouse Cloud. There are no automatic schema migrations.
- **Own telemetry.** Every export is traced and written to standard output. Before high-volume use, sample traces and
  export over OTLP instead.
- **Late retries.** The default window of 10,000 inserts per point table covers about 10 seconds at 1,000 inserts per
  second. Larger windows are supported.
- **Several instances.** Independent caches can leave descriptive fields stale until the next UTC day.
- **Timestamps.** The service accepts past and future observations through 2106-02-07 06:28:15 UTC.
- **Security.** OTLP clients are unauthenticated. Both connections use plaintext. XXH3 offers no protection against
  deliberate collisions between tenants.

## Building and testing

```shell
go build ./...
go test ./...                      # unit tests
go test -race ./...
go test -tags integration ./...    # needs Docker; starts its own ClickHouse
```

The integration tests cover the path from gRPC to ClickHouse, retry deduplication, startup checks, and that time-range
queries read only part of the data. `make` has shortcuts for the common commands. GitHub Actions runs these checks and the
Compose setup for pull requests and pushes to `main`.
