# Advanced Topics

## Table of Contents

-   [Introduction](#introduction)
-   [Public links with download restrictions](#public-links-with-download-restrictions)
    -   [Sharing and gateway configuration](#sharing-and-gateway-configuration)
    -   [Quota and expiration semantics](#quota-and-expiration-semantics)
    -   [Download metadata](#download-metadata)
-   [Object Bucket-Based Storage System](#object-bucket-based-storage-system)
    -   [Bucket name convention](#bucket-name-convention)
    -   [File name convention](#file-name-convention)
    -   [Data origin](#data-origin)
    -   [Default Data Access](#default-data-access)
    -   [Storage quotas](#storage-quotas)
-   [FDA Execution Lifecycle](#fda-execution-lifecycle)
    -   [Status & Progress](#status--progress)
    -   [Last Execution](#last-execution)
    -   [Flow](#flow)
-   [Asynchronous Processing & Job System](#asynchronous-processing--job-system)
    -   [Sliding windows and partitioning](#sliding-windows-and-partitioning)
    -   [Lazy FDAs and the onDemand refresh policy](#lazy-fdas-and-the-ondemand-refresh-policy)
    -   [Multi-instance coverage](#multi-instance-coverage)
-   [Uploading Tabular Data](#uploading-tabular-data)
    -   [File Format Support](#file-format-support)
    -   [Conversion Process](#conversion-process)
    -   [Handling Large Files](#handling-large-files)
    -   [Automatic DA Creation](#automatic-da-creation)
-   [DuckDB memory management](AdvancedTopics/duckdb_memory_management.md)
    -   [Automated window-memory regression scenarios](AdvancedTopics/duckdb_memory_management.md#automated-window-memory-regression-scenarios)
-   [SQL Pattern Matching in DA Queries](#sql-pattern-matching-in-da-queries)
-   [SQL Output for Only-Fresh FDAs](#sql-output-for-only-fresh-fdas)
-   [Numeric Precision](#numeric-precision)
    -   [Integers beyond 2^53 on the client side](#integers-beyond-253-on-the-client-side)
    -   [DA params](#da-params)
    -   [Cached FDAs over PostgreSQL and `NUMERIC`](#cached-fdas-over-postgresql-and-numeric)
-   [Pentaho CDA Compatibility Layer](#pentaho-cda-compatibility-layer)
    -   [Endpoint](#endpoint)
    -   [Purpose](#purpose)
    -   [Architectural Principle](#architectural-principle)
    -   [Pagination Behavior](#pagination-behavior)
    -   [Limitations](#limitations)
-   [Time Column Behavior](#time-column-behavior)
    -   [Requirements](#requirements)
    -   [Validation Modes](#validation-modes)
        -   [Strict Mode (default)](#strict-mode-default)
        -   [Unchecked Mode](#unchecked-mode)
    -   [Column Name Matching](#column-name-matching)
        -   [Valid Examples](#valid-examples)
    -   [Error Messages](#error-messages)
-   [🧭 Navigation](#-navigation)

## Introduction

The `FDA` app interacts and communicates with various systems. To keep that communication tidy we have multiple
documentation files describing the different structures and functionalities involved. This file documents the advanced
topics and FDA internals that don't fit in the other documents.

## Public links with download restrictions

FDA creation accepts optional `maxDownloads`, `expirationDate` and `validityPeriod` fields:

```json
{
    "id": "audit",
    "query": "SELECT * FROM public.events",
    "maxDownloads": 5,
    "validityPeriod": "7 days"
}
```

`maxDownloads` must be a positive safe integer. Omit it for unlimited downloads. Supply either a future `expirationDate`
(an ISO 8601 timestamp with seconds and timezone, such as `2027-01-21T12:00:00Z`) or a `validityPeriod`, never both.
Durations use an amount-and-unit format, for example `3 days`, `6 weeks`, `1 month` or `12 hours`, and must be positive.
A unit without an amount means one unit. Units have fixed lengths, the same ones used for `refreshInterval`: months are
30 days and years are 365 days. They are not calendar months or years, unlike `fetchSize` and `windowSize`; for example,
`1 month` requested on `2026-01-31T10:00:00Z` expires on `2026-03-02T10:00:00Z`. Invalid policies return
`400 InvalidDownloadPolicy` before provisioning begins. The same fields are accepted on `POST /{visibility}/fdas/upload`
as multipart form fields; empty strings in these multipart fields are ignored. See the
[API reference](03_api.md#fda-payload-datamodel) for the payload datamodel.

The validity period starts when creation is requested, not when the first fetch completes. It is stored as an absolute
expiration date. Existing FDAs and new FDAs without restrictions retain their previous behavior. Policies are also
enforced if configured on a private FDA; they do not change its visibility or authorization.

### Sharing and gateway configuration

A cached FDA can be shared using its DA URL, for example:

```text
/public/fdas/audit/das/defaultDataAccess/data?service=trantor&servicePath=%2Fpublic&outputType=csv
```

Only-fresh FDAs are shared the same way, through the DA URL. No authentication headers are required by FDA itself. In
deployments with a gateway, explicitly allow anonymous access only to the intended public data routes. Keep creation,
updates, deletion, listing, datasources and FDA/DA metadata protected: metadata can contain query definitions and
storage configuration. Do not expose private routes, or enable anonymous CDA compatibility routes without validating
their resolved visibility and tenant. Public links are not secret or signed tokens, and FDA identifiers are not an
authorization mechanism.

### Quota and expiration semantics

Each admitted data request consumes one download, including empty results, individual pagination requests and client
retries. The quota is shared by all DAs, formats, cached/fresh query paths and CDA compatibility access for the FDA.
Invalid request parameters, missing DAs and unavailable snapshots do not consume quota. If the query fails before any
data is sent (for example, a DuckDB or datasource error), the reserved download is given back. A download is not given
back if the stream fails or the connection is interrupted after data has started to be sent. Reservations are atomic in
MongoDB, so multiple API instances cannot exceed the configured quota. If MongoDB is unavailable, the request fails
without delivering data. Download responses carry `Cache-Control: no-store`; configure proxies and CDNs to respect it,
disable cache overrides and purge any previously cached public responses.

At or after expiration, new downloads return `410 FDAExpired`. Exhausted quotas return `410 DownloadLimitReached`.
Expiration takes precedence when both conditions hold. Already admitted streams can finish. Neither condition deletes
the FDA or its objects, cancels scheduled refreshes, or prevents authorized metadata and management access. Refreshes do
not reset the quota or extend the expiration date.

### Download metadata

FDA detail and list responses expose `maxDownloads`, `downloadsUsed`, `remainingDownloads`, `expirationDate` and
`downloadStatus` (`available`, `expired` or `exhausted`) when a policy is configured. `null` means unlimited downloads
or no expiration, respectively. The policy status is independent of snapshot readiness. Remaining downloads are
informational, not a reservation; another client may consume them before the next request. These fields are read-only
and are not the buffered `access.count` statistics. Expiration enforcement uses MongoDB's clock; the informational
metadata status uses the API clock, so keep host clocks synchronized.

## Object Bucket-Based Storage System

`FDA` uses an object bucket-based storage system to efficiently store the data to query. In this section we have the
topics related to this system.

-   [Bucket name convention](#bucket-name-convention)
-   [File name convention](#file-name-convention)
-   [Data origin](#data-origin)
-   [Default Data Access](#default-data-access)
-   [Storage quotas](#storage-quotas)

### Bucket name convention

When creating a _FDA_ we fetch the data from `PostgreSQL` and store inside a _bucket_ in our storage system. The name of
this _bucket_ is fixed and derived from the `fiware-service` of the _FDA_, replacing `_` with `-`. \
The `FDA` app **does not** create the bucket when uploading a _FDA_ to the object bucket-based storage system, it instead
rises an error. This is because we want to manage the bucket permissions so we prefer to create the bucket previously by
hand.

Current naming convention:

| service        | bucket name    |
| -------------- | -------------- |
| `service_name` | `service-name` |

Known restriction: bucket name normalization can generate collisions (for example `service_name` and `service-name` map
to the same bucket). This restriction is currently accepted.

### File name convention

The `PostgreSQL` data is uploaded to the `Object Bucket-Based Storage System` in a _parquet_ file using an object key
scoped by `Fiware-ServicePath` and `fdaId`.

-   Base object key: `servicePathScope/fdaId`
-   Non-partitioned FDA: `servicePathScope/fdaId.parquet`
-   Partitioned FDA: `servicePathScope/fdaId/**/*.parquet`
-   Root service path (`/`) is not allowed

This object key is updated and removed in sync with the _fda_ information in `MongoDB`.

### Data origin

When creating a _FDA_ we cannot specify the database from where we want to fetch the data. In _FDA_ we are always gonna
use the `fiware-service` value as the _database_ name.

### Default Data Access

FDA can automatically create a built-in DA named `defaultDataAccess` when a new FDA is created.

When `validationMode` is set to `unchecked` at FDA creation, synchronous validation is skipped and `defaultDataAccess`
is not created at that moment, even if default DA creation is enabled.

This topic covers:

-   creation rules
-   automatic optional filters
-   `timeColumn` range support through `start` / `finish`
-   pagination through `pageSize` / `pageStart`
-   scope limited to cached DAs after the fresh-query split

Full documentation available at: [`Default Data Access`](/doc/AdvancedTopics/default_data_access.md)

### Storage quotas

The storage used by a `Fiware-Service` is limited with a MinIO hard quota on its bucket, set by the operator with `mc`.
When a fetch reaches the quota the FDA ends in `failed` with a `StorageQuotaExceeded` error, the temporary objects are
removed and the last published data keeps being served.

Full documentation available at: [`Storage quotas`](/doc/AdvancedTopics/storage_quotas.md)

---

## FDA Execution Lifecycle

Each `FDA` has **operational fields** (`status`, `progress`, `initFetch`, `lastFetch`) that are **read-only** for
clients and reflect its asynchronous processing state.

### Status & Progress

| Status         | Progress | Description                                                  |
| -------------- | -------- | ------------------------------------------------------------ |
| `idle`         | 0        | Lazy FDA not fetched yet; the first query fetches it.        |
| `pending`      | 0        | A query asked for an on-demand fetch, waiting for a fetcher. |
| `fetching`     | 0–20     | Data is being retrieved from the source.                     |
| `transforming` | 20–60    | Data is being transformed (e.g., CSV → Parquet).             |
| `uploading`    | 60–80    | Data is being uploaded to object storage.                    |
| `completed`    | 100      | Processing finished successfully.                            |
| `failed`       | 0        | Processing failed at any step.                               |
| `deleting`     | —        | The FDA is being deleted; refreshes are skipped.             |

### Last Execution

`initFetch` records when the current/last fetch cycle started, and `lastFetch` records when the last successful cycle
completed. The execution time for each cycle can be estimated as `lastFetch - initFetch`.

### Flow

-   On `POST /{visibility}/fdas` or `PUT /{visibility}/fdas/:fdaId`, FDA starts **fetching** (progress 0). If a
    `refreshPolicy` is defined, subsequent refreshes are scheduled via the job system (agenda). A lazy or `onDemand` FDA
    is created `idle` instead and goes through `pending` when a query asks for its data (see
    [Lazy FDAs](#lazy-fdas-and-the-ondemand-refresh-policy)).
-   `transforming` → `uploading` as processing steps complete.
-   On success → `completed` (progress 100).
-   On error → `failed` (progress 0).
-   On `DELETE /{visibility}/fdas/:fdaId`, the FDA moves to `deleting` only if it is `completed`, `failed` or `idle`;
    otherwise the request is rejected with `409 FDAProcessing`. Refresh jobs that start while an FDA is `deleting` (or
    after it has been removed) are skipped without touching object storage.

---

## Asynchronous Processing & Job System

`FDA` executes heavy data operations using a background job system based on **agenda**. Jobs are persisted in
**MongoDB** and executed outside the HTTP lifecycle.

This architecture:

-   Decouples API from processing logic
-   Improves scalability
-   Enables state persistence and recovery
-   Provides execution traceability and respects FDA `refreshPolicy` to schedule automatic refreshes.
-   Window-based FDAs can additionally use a periodic consistency refresh to rebuild the FDA from the source and recover
    delayed historical rows.

👉 Full documentation available at:
[`Async Processing & Job Architecture`](/doc/AdvancedTopics/async_processing_and_jobs.md)

### Sliding windows and partitioning

Using **agenda** and it's job system `FDA` supports an special refresh modality. In the sliding window refresh modality
the user can schedule periodic jobs to retrieve data inside a specific time interval (e.g. the data of the last month).
This functionality pairs really well with the _partitioning_ of parquet files and they are intended to be used together
for performance optimization, but the freedom in the configuration granted to the user can cause some problems.

When delayed historical data is a concern, a periodic consistency refresh can complement the incremental sliding-window
jobs by rebuilding the FDA end to end at a lower frequency (for example, weekly or monthly).

👉 Full documentation available at:
[`Sliding windows and partitioned files`](/doc/AdvancedTopics/sliding_windows_and_partitioning.md)

### Lazy FDAs and the onDemand refresh policy

A cached FDA can be created `lazy`, so that nothing is fetched or scheduled until its first query, or with the
`onDemand` refresh policy, a cache with an expiration time (`maxAge`) that is only refreshed when a query finds it
expired. Queries that find no data wait for a single shared fetch, up to `FDA_ON_DEMAND_WAIT_TIMEOUT_MS`. With
partitioning, `onDemand` refreshes are incremental and can keep a sliding window (`windowSize`).

👉 Full documentation available at: [`Lazy FDAs`](/doc/AdvancedTopics/lazy_fdas.md)

### Multi-instance coverage

This topic summarizes the current multi-instance architecture and operational considerations: distributed job
coordination, role-based scaling, query lifecycle behavior, fresh-query limits, and connection pooling.

👉 Full documentation available at: [`Multi-instance coverage`](/doc/AdvancedTopics/multi_instance_coverage.md)

---

## Uploading Tabular Data

FDA supports publishing tabular data directly from CSV, XLS, or XLSX files via the `POST /{visibility}/fdas/upload`
endpoint. This feature is ideal for static datasets that do not come from a live database.

Uploaded FDAs are datasource-less. They do not reference a PostgreSQL or MongoDB datasource, so their `datasourceId` and
`query` metadata fields are stored as `null`.

#### File Format Support

-   **CSV**: Detected by MIME type `text/csv` or extension `.csv`. Parsed using `csv-parse` with automatic delimiter
    detection.
-   **XLS / XLSX**: Detected by MIME types `application/vnd.ms-excel` and
    `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`, or extensions `.xls`/`.xlsx`. Data is read from
    every sheet with a valid header row, headers are unioned, and rows are merged into one canonical CSV representation.

#### Conversion Process

1. The API receives the file in a local directory (`FDA_UPLOAD_TMP_DIR`), copies it to the bucket of the service under
   `tmp/<servicePath>/<fdaId>.upload/` and removes the local copy before answering. The upload job only carries the key
   of that object, so the file is not kept in memory or in the job queue, and the API and the Fetcher can run on
   different hosts without sharing any directory. If the copy fails, the FDA is not created and the request returns
   `503 UploadError`, or `507 StorageQuotaExceeded` when the bucket quota is exceeded.
2. The Fetcher reads the file from object storage, parses it and converts it to a canonical CSV format.
3. The CSV is uploaded to object storage under a temporary key (`tmp/<fdaId>_<timestamp>.csv`).
4. DuckDB reads the CSV using `read_csv_auto` and exports it to Parquet with optional partitioning and compression.
5. The temporary CSV and the uploaded file are deleted, whether the upload job completes or fails. If the Fetcher stops
   in the middle of the job, the uploaded file is kept so that the job can run again, and it is removed with the FDA if
   the FDA is deleted.

#### Handling Large Files

The maximum file size is controlled by the environment variable `FDA_MAX_UPLOAD_SIZE` (default 50 MB). This limit can be
adjusted to suit your infrastructure. For larger files, consider using direct S3 uploads or chunked streaming, but the
current implementation is designed for moderate-sized datasets.

#### Automatic DA Creation

If the instance default or the request enables it, a `defaultDataAccess` DA is created after a successful upload. This
DA provides basic querying capabilities (e.g., `SELECT * LIMIT 10`) and can be extended with custom parameters.

---

## SQL Pattern Matching in DA Queries

A DA `query` can use standard SQL clauses such as `LIKE` together with a parameter, for example:

```sql
SELECT * WHERE name LIKE $name_pattern
```

with a matching param definition:

```json
{ "name": "name_pattern", "type": "Text", "default": "%" }
```

This is **not** a built-in FDA feature. `LIKE`, wildcards (`%`, `_`), and any other pattern-matching syntax are plain
SQL, evaluated by the underlying query engine exactly as written in the `query` field. FDA only substitutes the declared
`params` into the query text; it does not interpret, validate, or add any special meaning to the pattern itself. Whether
a value like `%value%` performs a "contains" match, a prefix match, or something else depends entirely on how the SQL
clause is written and on the value supplied for the parameter, whether via its `default` or at query time.

---

## SQL Output for Only-Fresh FDAs

Only-fresh PostgreSQL FDAs can return any DA result as a plain-text SQL script, similar to `pg_dump` plain output, that
recreates it as a table in another PostgreSQL or TimescaleDB database (`outputType=sql` or `Accept: application/sql`).
The script runs in a single transaction, keeps the exact source column types, writes the rows as `INSERT` statements or
as a `COPY ... FROM stdin` block, and can turn the table into a TimescaleDB hypertable.

👉 Full documentation available at: [`SQL output`](/doc/AdvancedTopics/sql_output.md)

---

## Numeric Precision

FDA returns numeric database values as JSON numbers, and date values as ISO 8601 strings, in every response format
(JSON, NDJSON and CSV) and for both cached and fresh queries. Integers keep all their digits, including 64-bit and
128-bit integers (`BIGINT`, `HUGEINT`, ...) beyond ±9007199254740991 (`Number.MAX_SAFE_INTEGER`, 2^53 − 1), which are
written as exact JSON numbers such as `{"big_value": 9007199254740993}`.

| SQL type                                   | JSON / NDJSON value                     | CSV value |
| ------------------------------------------ | --------------------------------------- | --------- |
| `SMALLINT`, `INTEGER`, `REAL`, `DOUBLE`    | number                                  | digits    |
| `BIGINT`, `HUGEINT`, `UBIGINT`, `UHUGEINT` | number, with all its digits             | digits    |
| `DECIMAL`, `NUMERIC`                       | string with its exact scale (`"12.34"`) | `12.34`   |

`DECIMAL` / `NUMERIC` values are the one exception to the number rule: they are returned as strings so that their exact
value and scale (`"1.50"`) are preserved.

### Integers beyond 2^53 on the client side

The JSON that FDA returns is exact, but some JSON parsers are not. JavaScript's `JSON.parse` reads every number as a
double, so `9007199254740993` becomes `9007199254740992` **in the client**. Parsers in most other languages (Python,
Java with `BigInteger`/`long`, `jq` 1.7+) keep the value. If a JavaScript client needs those values exactly, either
parse the response with a big-number-aware parser or return the column as text from the DA query:
`CAST(big_value AS VARCHAR) AS big_value`.

### DA params

A param declared as `Number` whose value is an integer beyond the safe range is bound to the query as an exact integer,
so `WHERE big_value = $big_value` matches a `BIGINT` column. See [Params](/doc/03_api.md#params) for details and for the
`Text` + `CAST` alternative when exact decimal comparisons are needed.

### Cached FDAs over PostgreSQL and `NUMERIC`

A cached FDA over PostgreSQL stores `NUMERIC` columns as `DOUBLE` in its snapshot, so they are returned as numbers. A
`CAST(... AS DECIMAL(p, s))` in the DA query returns them as decimal strings with a fixed scale, but it cannot recover
digits beyond double precision that were already lost when the snapshot was stored.

---

## Pentaho CDA Compatibility Layer

FDA includes a compatibility layer to support legacy Pentaho CDA clients.

### Endpoint

```
GET /plugin/cda/api/doQuery
POST /plugin/cda/api/doQuery
```

### Purpose

This layer:

-   Translates CDA-style requests into FDA execution calls
-   Resolves `service` from `path` if not explicitly provided
-   Resolves `visibility` and `servicePath` from `path` (with `servicePath = /<visibility>`)
-   Resolves `fdaId` from the end of `path` field if it includes more than `service` and `visibility`, otherwise
    defaults to `dataAccessId`. It strips the `fdaId` at the end of the path of the `.cda` extension if present
-   Uses `dataAccessId` as DA identifier
-   Extracts parameters prefixed with `param`
-   Forwards pagination parameters (`pageSize`, `pageStart`) without transformation
-   Adapts FDA results into CDA-compatible format:

    -   `{ metadata, resultset, queryInfo }`

### Architectural Principle

The compatibility layer is intentionally thin.

It:

-   Does **not** enforce query semantics
-   Does **not** modify parameter naming
-   Does **not** inject sorting or pagination logic
-   Does **not** implement operator logic

All query behavior (filters, pagination, sorting) must be explicitly defined at the DA level.

This guarantees:

-   Clean separation between transport and execution
-   Predictable behavior
-   No hidden semantics
-   Backward compatibility without polluting FDA core logic

> In CDA mode, if no explicit `cda` field is provided, the FDA identifier defaults to the same value as `dataAccessId`.
> This allows a 1:1 mapping between legacy CDA definitions and FDA datasets.

### Pagination Behavior

If the DA includes a `__total` field in its result:

```
queryInfo.totalRows = __total
```

Otherwise:

```
queryInfo.totalRows = resultset.length
```

### Limitations

Currently unsupported features:

-   `param_not_` operator
-   Dynamic comparison operators (`>`, `<`, `!=`)
-   Dynamic sorting
-   NDJSON streaming in CDA mode

These may be implemented in future versions if required.

Detailed reference available at: [`CDA legacy compatibility`](/doc/AdvancedTopics/cda_legacy_compatibility.md)

---

## Time Column Behavior

The `timeColumn` parameter is used for:

-   **Window refresh policies**: Determines the range of data to refresh
-   **Partitioning**: Used to partition the Parquet file in object storage

### Requirements

The `timeColumn` must be of a **temporal type** (`TIMESTAMP`, `TIMESTAMPTZ`, `DATE`) for window refresh policies and
partitioning to work correctly. The system needs to:

1. Compare the column with timestamps in `WHERE` clauses
2. Partition data by time intervals
3. Order data chronologically

**Valid temporal types:**

-   `TIMESTAMP`
-   `TIMESTAMPTZ`
-   `DATE`
-   `TIME`

### Validation Modes

The behavior of `timeColumn` validation depends on the `validationMode` setting:

#### Strict Mode (default)

In `strict` mode, the system validates that the `timeColumn` exists in the query result schema **before** creating the
FDA. If the column is not present, the creation fails with a clear error message.

For cached MongoDB FDAs, `strict` mode also requires the query to declare its output columns using a `projection` or a
final `$project`/`$group` stage. See
[Schema generation for schemaless datasources](/doc/02_architecture.md#schema-generation-for-schemaless-datasources).

#### Unchecked Mode

In `unchecked` mode, the system **does not validate** the presence of `timeColumn` during creation. However, if the
column is missing and you configure `refreshPolicy` or `partitioning`, the system will fail at runtime

### Column Name Matching

The `timeColumn` value must match the **name of the column as it appears in the result set** (after applying any
aliases).

#### Valid Examples

```sql
-- Unqualified column
SELECT timeinstant, id, name FROM users
-- timeColumn: "timeinstant"

-- Qualified column
SELECT u.timeinstant, u.id, u.name FROM users u
-- timeColumn: "timeinstant"

-- Column with alias (use the alias name)
SELECT timeinstant AS ts, id, name FROM users
-- timeColumn: "ts" (NOT "timeinstant")

-- Valid: DATE_TRUNC returns TIMESTAMP
SELECT DATE_TRUNC('year', observed_at) AS year FROM table

-- SELECT * (implicitly includes all columns)
SELECT * FROM users
-- timeColumn: "timeinstant" (if the column exists)
```

### Error Messages

When `timeColumn` validation fails in `strict` mode, the error response includes:

-   HTTP status: `400 Bad Request`
-   Error code: `InvalidParam`
-   Description: Lists the available columns to help you correct the query

Example error:

```json
{
    "error": "InvalidParam",
    "description": "Time column \"timeinstant\" is not present in the SELECT clause of the FDA query."
}
```

---

## 🧭 Navigation

-   [⬅️ Previous: Config And Operational Guide](/doc/04_config_operational_guide.md)
-   [🏠 Main index](../README.md#documentation)
-   [➡️ Next: Testing](/doc/06_testing.md)
