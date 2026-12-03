# Sliding Window Refresh & Partitioned Storage

These two mechanisms—**sliding window refresh** and **partitioned file storage**—can operate independently, but they are
most effective when used together. Combined, they enable efficient incremental ingestion and controlled data lifecycle
management, significantly improving performance and scalability.

---

## Sliding Window

The **sliding window** is a refresh strategy that limits data ingestion to a moving temporal range. Instead of
reprocessing the entire dataset, only the most recent slice of data is fetched and updated.

Each configuration parameter is described in detail in the [API documentation](../03_api.md/#refresh-policy-object), but
the key fields are summarized below:

| Field                        | Description                                                                                                                                                                                                                                                                      |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `type`                       | Must be set to `window` to enable sliding window behavior.                                                                                                                                                                                                                       |
| `refreshInterval`            | Defines how often the window refresh runs. It accepts either a human interval such as `1 hour` or a cron expression.                                                                                                                                                             |
| `consistencyRefreshInterval` | Optional lower-frequency schedule for a full FDA rebuild that helps recover delayed historical data. It must be greater than `refreshInterval`, otherwise `InvalidParam` error response will be got                                                                              |
| `fetchSize`                  | Defines the **time range** of data to fetch on each refresh, as a number and a unit. For example, `week` fetches data from the last week and `3 months` from the last three months. With partitions, its unit must be the partition one. It cannot be greater than `windowSize`. |
| `windowSize`                 | Specifies the total retention window (e.g., data from last month), defining which data should be preserved and which should be discarded.                                                                                                                                        |

Both `postgres` and `mongodb` datasources support sliding-window refresh. In both cases, the configured time range is
applied to the source query, with the exact implementation depending on the datasource.

-   **Postgres**: the configured query is wrapped as a subquery and filtered by `timeColumn`:
    `SELECT * FROM (<query>) q WHERE <timeColumn> >= TIMESTAMP '<start>' AND <timeColumn> < NOW()`.

-   **MongoDB**: for `filter` queries, the time range is combined with the existing filter using `$and`. For
    `aggregation` queries, it is added as a `$match` stage at the beginning of the pipeline. Therefore, `timeColumn`
    must be a raw field of the source collection, available before any other pipeline stage, and contain BSON `Date`
    values.

    The same applies to `filter` queries with a `projection`: the time condition is evaluated on the stored documents
    before the projection is applied, so `timeColumn` cannot be an alias or expression created in the projection. An FDA
    with `"projection": { "date_to": "$dateObservedTo" }` and `"timeColumn": "date_to"` would complete with no rows, so
    it is rejected with `400 InvalidMongoFDAContract`. Project the raw field with `1` (or `true`) instead:
    `"projection": { "dateObservedTo": 1 }` and `"timeColumn": "dateObservedTo"`.

In both datasources, the upper bound is evaluated at query execution time: Postgres uses `NOW()`, while MongoDB uses
`$expr` with `$$NOW`. This ensures that the current time is determined by the database server when each scheduled
refresh job runs.

The lower bound is also computed every time a scheduled job runs, from the FDA configuration: the recurring refresh
fetches from `fetchSize` ago (from the start of that partition in partitioned FDAs) and the consistency refresh from
`windowSize` ago. Neither of them stores its query, so their time range moves with each run.

### Recurring refresh and consistency refresh overlap

The recurring refresh and the consistency refresh are independent jobs, so their schedules can coincide (for example, an
hourly refresh and a consistency refresh every 24 hours both fire at midnight). They never run at the same time: each
refresh takes the lock of the FDA, and a refresh that finds it taken waits and runs after the one in progress (see
[FDA lock](async_processing_and_jobs.md#fda-lock)).

-   The consistency refresh has a higher scheduling priority, so when both are due at the same instant (typical with
    cron expressions) it is the one that starts first.
-   Neither of them is skipped. A recurring refresh that waits for a consistency refresh runs after it, and the other
    way round. The recurring one repeats a small part of the work, but no rows are left out: a recurring refresh that
    was skipped would leave a gap until the next consistency refresh when `fetchSize` covers only one `refreshInterval`.

This matters most for long refreshes, and when `consistencyRefreshInterval` is a multiple of `refreshInterval` (e.g.
every hour vs. every 24 hours), because then the schedules coincide regularly.

### Bootstrap snapshot and object storage

A cached MongoDB FDA created in `strict` mode needs a schema before its first refresh. A zero-row Parquet snapshot is
therefore created synchronously when the FDA is created.

For MongoDB, the snapshot columns come from the query's declared output (`projection` or final `$project`/`$group`
stage). Their types are not known yet, so the persisted schema stores them as `null` (internally, the empty snapshot
Parquet uses `VARCHAR` columns). After the first refresh, the persisted schema is replaced with the types of the
materialized Parquet.

The zero-row snapshot is especially important for partitioned FDAs. Without it, the initial unfiltered snapshot could
create a partition based on the first document returned by MongoDB, even though that document may fall outside the
configured sliding window. The regular windowed refresh would then not revisit that partition.

---

## Partitioned Files

DuckDB supports **partitioned Parquet writes**, enabling data to be physically organized by time-based dimensions (e.g.,
year, month, day).

This approach allows the system to:

-   Avoid full dataset rewrites
-   Perform efficient incremental updates
-   Target specific partitions for deletion or refresh

For example, using a `day` partitioning strategy results in a structure like:

```
fdaId/
  year=2020/
    month=08/
      day=23/
        data_0.parquet
```

Each partition contains only the data corresponding to its time slice, stored in MinIO.

By default (`FDA_DUCKDB_SORT_PARTITIONED_EXPORTS`), FDA sorts the rows by `timeColumn` before writing the partitions, so
each partition is written in one go. A partition can still hold more than one file (`data_0.parquet`, `data_1.parquet`,
...) when an export writes more partitions than `FDA_DUCKDB_PARTITIONED_WRITE_MAX_OPEN_FILES`. Queries read all of them,
and a refresh replaces every file of each partition it rewrites.

### Partition pruning

A DA usually filters by `timeColumn`, not by the partition columns (`year`, `month`, `day`, `week`), so by itself the
query engine cannot tell which partitions a request needs and opens all of them. The cost of a query then grows with the
number of partitions of the FDA, whatever the range requested.

To avoid it, a DA can declare which of its params bound `timeColumn` using [`timeRange`](../03_api.md#time-range). The
`defaultDataAccess` of an FDA with `timeColumn` declares it for its `start` and `finish` params. When such a DA is
queried on a partitioned FDA and at least one of those params has a value:

1. The partitions of the FDA are listed in object storage.
2. Only the files of the partitions overlapping the requested range are read. The range is widened by one day on each
   side, to cover time zone differences between the received values and the partition a row was stored in.
3. The DA query runs unchanged on those files, so its own `timeColumn` filter still gives the exact bounds.

This works for every partition type, for ranges spanning several months or years and for open-ended ranges (only `start`
or only `finish`). If no partition overlaps the range, the result is empty.

Things to keep in mind:

-   `timeRange` does not filter rows. A DA that declares it must also filter `timeColumn` with those params in its
    `query`. If it declares params that the query does not use as bounds of `timeColumn`, rows are silently left out.
-   The values must be readable as a date (for example ISO 8601, `2025-06-01T00:00:00Z`). If one is not, the query reads
    every partition.
-   A request that sends neither bound reads every partition.
-   Columns are combined by name only across the partitions that are read (see
    [Source schema changes](#source-schema-changes)). In an `unchecked` FDA, a DA that references a column existing only
    in partitions outside the requested range fails instead of returning `NULL` for it.
-   A custom DA without `timeRange` can still filter directly on the partition columns with literal values, e.g.
    `WHERE year = 2025 AND month = 6`.

---

## Interaction & Design Considerations

While both features are independent in configuration, they are tightly coupled in practice:

-   The **sliding window** controls _what data is fetched_
-   The **partitioning strategy** controls _how that data is stored_

This separation provides flexibility, but also introduces potential misconfigurations.

### Fetching several partitions on each refresh

A refresh replaces every partition it writes. So, in a partitioned FDA, the recurring refresh starts at the beginning of
the oldest partition it covers instead of exactly `fetchSize` ago. For example, with `month` partitions, a refresh on
November 4th with `fetchSize` `month` fetches from October 1st, and with `3 months` from August 1st. Otherwise the
oldest partition would be rewritten with only part of its rows.

A `fetchSize` of several partitions (e.g. `3 months` with `month` partitions) is useful when the source publishes data
late but within a known delay: every refresh fetches the whole delay again, so late rows show up in the next refresh
without waiting for a consistency refresh.

### ⚠️ Common Pitfalls

-   **Partition granularity larger than refresh frequency** If partitions are coarser than the refresh interval (e.g.,
    monthly partitions with daily refresh), updates may require:

    -   deleting entire partitions
    -   re-fetching overlapping data This reduces efficiency and increases processing cost.

-   **Mismatched refresh and cleanup cadence** If the cleanup cadence implied by `refreshInterval` differs significantly
    from the intended retention behavior:

    -   shorter intervals may prematurely shrink the dataset
    -   longer intervals may allow unnecessary data accumulation

    This leads to **inconsistent data window sizes over time**.

-   **Historical gaps outside the incremental window** If a source delivers late rows, an incremental refresh may miss
    them until the next consistency rebuild.

---

## Source schema changes

On each sliding-window refresh, only the partitions of the latest `fetchSize` are rewritten. Older partitions keep the
columns and types they were written with. If the source changes its shape (a column is added, removed or renamed, or its
type changes), partitions written before and after the change will differ.

Partitioned FDAs are read with DuckDB's `union_by_name` option, so partitions are combined by column name:

-   A column present only in some partitions is returned as `NULL` for the rows of the other partitions.
-   A renamed column shows up under both names, each one `NULL` where it does not exist.
-   A column stored with different types in different partitions is unified to a common type (for example, `BIGINT` and
    `VARCHAR` become `VARCHAR`). The persisted `schema` reports that unified type.

How a source change is handled depends on the `validationMode`:

-   **`strict`**: the persisted `schema`, the stored partitions and the DAs are kept consistent with each other. A
    source change is detected and adopted by rebuilding the FDA.
-   **`unchecked`**: best effort. Each refresh stores whatever the source returns, and `union_by_name` lets queries
    combine partitions with different shapes.

| FDA                               | After a source schema change                                                                                                                                                                                                                                                                                                            | Recovery                                                                                                                                  |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| PostgreSQL, `strict`              | Every refresh compares the columns of the source query (names, order and types) with the persisted `schema`. If they differ, that refresh becomes a full rebuild: it fetches the whole `windowSize` (or the whole query without it), rewrites every partition, removes the partitions it did not rewrite and persists the new `schema`. | Automatic. If the `timeColumn` is no longer in the source, the refresh fails with `InvalidParam` until the source or the FDA is fixed.    |
| PostgreSQL / MongoDB, `unchecked` | New partitions are written with the columns of the current data and older partitions keep the previous ones. Queries combine them by name.                                                                                                                                                                                              | Not required. A `PUT` or a consistency refresh rewrites every partition inside `windowSize` with the current columns.                     |
| MongoDB, `strict`                 | Columns are fixed by the declared projection, so source changes do not add or remove columns. Types are inferred on every refresh: a window in which a field is always missing stores it as `VARCHAR`, which makes the unified type of that column `VARCHAR`.                                                                           | Use an explicit `CAST` in DAs that compare such fields with non-text values. The type is restored once those partitions leave the window. |

The `defaultDataAccess` is not regenerated when the `schema` changes: it keeps the columns and filters computed when the
FDA was created. Custom DAs that reference a removed or renamed column fail once no partition contains it anymore: right
after the rebuild in `strict` FDAs, and when the last old partition is rewritten or leaves the window in `unchecked`
ones.

---

## Recommended Approach

For optimal performance and predictability:

-   Align **partition granularity** with **refresh frequency** (e.g., daily refresh → daily partitions)

-   Keep the **refresh cadence** consistent with the intended cleanup cycle
-   Add a **consistency refresh** at a lower cadence when you need to recover delayed historical rows without paying the
    cost of full rebuilds on every fetch

-   Define a **clear retention window** (`windowSize`) to maintain a stable dataset size

---

By combining sliding window ingestion with partition-aware storage, the system achieves:

-   efficient incremental updates
-   minimal data duplication
-   scalable long-term data management

---

## Integration Test Scenarios

The integration suite includes real PostgreSQL-based scenarios to validate sliding-window behavior end-to-end:

-   Sliding window with daily partitioning (`fetchSize=day`, `partition=day`)
-   Sliding window fetching several partitions (`fetchSize=3 months`, `partition=month`), where a late row in the oldest
    month is fetched by the next refresh without losing the rows already stored in that partition
-   Sliding window with refresh intervals smaller than the partition (`refreshInterval=12 hours`, `partition=week`)
-   Manual FDA update (`PUT /fdas/:fdaId`) after creation, validating that rows outside the configured window are
    excluded after refresh
-   Validation errors for common misconfigurations:
-   `fetchSize` with a unit different from `partition`
-   partition configured without `timeColumn`
-   invalid partition type

These checks are implemented in:

-   `test/integration/suites/slidingWindows.integration.tests.js`

Equivalent scenarios for MongoDB datasources (both `filter` and `aggregation` queries) are implemented in:

-   `test/integration/suites/mongoSlidingWindows.integration.tests.js`
