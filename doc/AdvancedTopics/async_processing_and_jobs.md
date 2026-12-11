# Async Processing & Job Architecture

## 1. Introduction

`FDA` uses an asynchronous processing model to execute data fetch and transformation operations. Instead of performing
heavy operations inside the HTTP request lifecycle, work is delegated to background jobs managed by **agenda** and
persisted in **MongoDB**.

This document explains:

-   Why background jobs were introduced
-   How Agenda is integrated
-   API / Fetcher runtime modes
-   How jobs are persisted in Mongo
-   How execution state is tracked
-   Cron and recurring execution capabilities
-   Backoff strategies and failure handling

---

## 2. Why Asynchronous Processing?

Originally, FDA processing was synchronous. That caused:

-   Long-running HTTP requests
-   Timeout risks
-   Hard-to-track execution state
-   Tight coupling between HTTP and data processing
-   Limited scalability

With the current asynchronous model:

-   API returns immediately (`202 Accepted`)
-   Execution state is persisted in Mongo
-   Jobs survive restarts
-   Processing can be distributed
-   Horizontal scaling becomes possible across nodes

---

## 3. High-Level Architecture

```
Client → API → Mongo (FDA metadata)
                ↓
        Agenda Job (persisted)
                ↓
            Fetcher Worker
                ↓
 PostgreSQL → Transform → Object Storage
```

### Responsibilities

| Component | Responsibility                          |
| --------- | --------------------------------------- |
| API       | Validate input & persist metadata       |
| MongoDB   | Store FDA state + Agenda jobs           |
| Agenda    | Schedule & coordinate background jobs   |
| Fetcher   | Execute data retrieval & transformation |

---

## 4. Runtime Modes (API / Fetcher / Mixed)

FDA supports **role-based execution**, controlled via environment variables:

```ts
FDA_ROLE_APISERVER: {
  type: 'boolean',
  default: true,
},
FDA_ROLE_FETCHER: {
  type: 'boolean',
  default: true,
},
FDA_ROLE_SYNCQUERIES: {
  type: 'boolean',
  default: false,
},
```

Startup logic:

```ts
if (config.roles.apiServer) {
  app.listen(PORT, ...)
}

if (config.roles.fetcher) {
  startFetcher()
}
```

### Supported Deployment Modes

| Mode            | API | Fetcher | Use Case                     |
| --------------- | --- | ------- | ---------------------------- |
| API-only        | ✅  | ❌      | Edge service, request intake |
| Fetcher-only    | ❌  | ✅      | Dedicated worker node        |
| Mixed (default) | ✅  | ✅      | Simple deployments           |

`FDA_ROLE_SYNCQUERIES` is an additional API capability flag (not a standalone worker role): when enabled, the API
accepts DA queries on only-fresh FDAs (`cached=false`), executed directly against the datasource.

To protect API workers from overload, fresh-query concurrency is bounded by `FDA_MAX_CONCURRENT_FRESH_QUERIES` (default
`5`). Extra requests return `429 TooManyFreshQueries`.

### Why This Matters

This enables:

-   Clean horizontal scaling
-   Worker autoscaling
-   Independent lifecycle management
-   Kubernetes-native deployment strategies

For example:

-   2 API replicas
-   5 Fetcher replicas
-   All sharing the same MongoDB

Because jobs are persisted in Mongo, any fetcher instance can pick them up safely.

---

## 5. Agenda Integration

We use **Agenda** as a Mongo-backed job scheduler.

### Initialization

Agenda:

-   Connects to MongoDB
-   Uses a dedicated collection: `agendaJobs`
-   Registers job definitions
-   Starts polling for due jobs

### Characteristics

-   Jobs are persisted
-   Survive restarts
-   Distributed locking
-   Retry support
-   Concurrency control
-   Supports backoff strategies

Reference:
[Agenda – Defining Job Processors](https://github.com/agenda/agenda?tab=readme-ov-file#defining-job-processors)

---

## 6. Job Persistence in MongoDB

Jobs are stored in:

Database:

```
fiware-data-access
```

Collection:

```
agendaJobs
```

Example document:

```json
{
    "_id": "69a5a54d58c119359dbfa615",
    "name": "refresh-fda",
    "type": "single",
    "data": {
        "fdaId": "fda_alarms",
        "query": "SELECT * FROM public.alarms",
        "service": "trantor",
        "lastModifiedBy": null
    },
    "nextRunAt": "2026-03-02T14:58:20.213Z",
    "priority": 0,
    "repeatInterval": "1 minute",
    "lockedAt": null,
    "failCount": null,
    "failReason": null,
    "failedAt": null,
    "lastFinishedAt": "2026-03-02T14:57:21.582Z",
    "lastRunAt": "2026-03-02T14:57:20.213Z"
}
```

### Important Fields

| Field            | Meaning                           |
| ---------------- | --------------------------------- |
| `name`           | Job type                          |
| `data`           | Business payload                  |
| `nextRunAt`      | Next scheduled execution          |
| `lockedAt`       | Distributed lock timestamp        |
| `failCount`      | Retry tracking                    |
| `failReason`     | Reason for failure                |
| `repeatInterval` | Recurring execution configuration |
| `lastRunAt`      | Last execution start              |
| `lastFinishedAt` | Last execution end                |

> **Key Implementation Detail:** Agenda ensures distributed locking of each job (`lockedAt` + `lockLifetime`), as long
> as the lock is renewed while the job runs (see below).

### Lock renewal

The lock of a job expires after `lockLifetime` (10 minutes, the Agenda default). When it expires, Agenda cannot stop the
running handler, but it frees its concurrency slot and starts the same job again. To prevent it, every job defined in
`src/fetcher.js` runs inside `keepJobLocked()` (`src/lib/jobs.js`), which calls `job.touch()` when the job starts and
every third of the `lockLifetime` (3 minutes and 20 seconds) until it ends:

-   A job runs only once at a time, however long it takes, and `FDA_MAX_CONCURRENT_REFRESH_JOBS` is respected.
-   If the process dies, nobody renews the lock and another execution picks up the job once the lock expires.
-   A renewal that fails is logged as `WARN` and retried on the next interval. It does not fail the job.

A renewal only means that the job has not ended, not that it is making progress. A job that hangs keeps its lock and its
concurrency slot until the Fetcher is restarted. Each renewal is logged as `INFO`, so a job that takes longer than
expected can be found in the logs by its FDA and `durationMs`:

```
job=refresh-fda | service=trantor | servicePath=/public | fdaId=fda_alarms | durationMs=600000 | msg=[Jobs] Job still running, lock renewed
```

How long a job can wait for the source or the object storage before failing is described in
[Jobs that do not end](#jobs-that-do-not-end).

The lock of a job does not prevent two different jobs of the same FDA from running at once, for example its recurring
refresh and its consistency refresh, or a manual refresh. That is what the FDA lock does.

### FDA lock

Every refresh of an FDA (`refresh-fda`, `refresh-fda-recurring` and `consistency-refresh-fda-recurring`) takes a lock on
the FDA before it starts, so that only one refresh of the same FDA runs at a time, in any Fetcher. FDAs of another
`fdaId`, `Fiware-ServicePath` or `Fiware-Service` are refreshed independently.

-   The lock is the `fetchLock` field of the FDA document (`owner` and `expiresAt`). It is taken with an atomic update
    of the FDA, together with its change to `fetching`, only if the FDA has no lock or its lock has expired.
-   It is renewed while the refresh runs, like the lock of the job (every third of 10 minutes), and released in the same
    write that sets the FDA `completed` or `failed`. If the process dies, the lock expires after 10 minutes and the next
    refresh takes it.
-   A refresh that finds the FDA locked fails with `FDABusy`, which is not reported in the FDA, and Agenda runs the same
    job again after `FDA_FETCHER_BUSY_RETRY_MS` (30 seconds by default) until the FDA is free. No refresh is lost: a
    manual refresh, the first fetch, an `onDemand` fetch, a consistency refresh and a recurring refresh all run after
    the one in progress. The retry is logged as `INFO`:

```
op=refresh-fda | fdaId=fda_alarms | retryInMs=30000 | msg=FDA is being refreshed by another job, retrying later: refresh-fda
```

-   A retried recurring job moves its next run: a job repeated every `1 hour` that was retried 30 seconds later runs one
    hour after that retry. Cron intervals are not affected.
-   A refresh that has lost its lock (because it could not renew it for 10 minutes, for example with MongoDB
    unreachable) checks it before publishing and is discarded with `FetchLockLost`, without publishing, without changing
    the status of the FDA and without removing the temporary objects, which may belong to the refresh that now holds the
    lock. If the lock is lost while the files are being published, after that check, the two refreshes can still publish
    over each other.

Other operations on the FDA do not take the lock:

-   **Deletion** is already exclusive: an FDA can only be deleted when it is not being refreshed (`409 FDAProcessing`).
    A refresh retried after the FDA was deleted finds it gone and ends without doing anything.
-   **`clean-partition`** only removes partitions older than `windowSize`, which a refresh does not write.
-   **Uploads** run a single job when the FDA is created, and an uploaded FDA cannot be refreshed.

A refresh that hangs keeps the FDA lock, as it keeps the lock of its job, and the other refreshes of that FDA are
retried until the Fetcher is restarted.

### Jobs that do not end

Since the lock of a job is renewed while it runs, a job that waits forever for an answer keeps its concurrency slot, and
its FDA stays `fetching`, until the Fetcher is restarted. With `FDA_MAX_CONCURRENT_REFRESH_JOBS=1`, one such job stops
every refresh of its type in that Fetcher. To avoid it, the connections a job uses have time limits. When one of them is
reached the job fails as any other failure: the FDA ends `failed` with the error, the locks are released, and the next
refresh runs normally.

| Waiting for                                    | Limit                                                                                          |
| ---------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Object storage, from the S3 client             | `FDA_OBJSTG_CONNECTION_TIMEOUT_MS` (10 seconds) and `FDA_OBJSTG_SOCKET_TIMEOUT_MS` (5 minutes) |
| Object storage, from DuckDB (reads and writes) | DuckDB `http_timeout` (30 seconds) and `http_retries` (3), its defaults                        |
| PostgreSQL host or network down                | TCP keepalive: the fetch fails in a little over a minute                                       |
| A lock in PostgreSQL (e.g. an `ALTER TABLE`)   | `FDA_PG_LOCK_TIMEOUT_MS`, disabled by default                                                  |
| A PostgreSQL query that runs for a long time   | None: a query may legitimately run for hours                                                   |
| A MongoDB source                               | None beyond the TCP keepalive of the MongoDB driver                                            |

Points to take into account when setting them:

-   `FDA_OBJSTG_SOCKET_TIMEOUT_MS` is a time **without activity**, not a limit on the duration of a request: an upload
    or a download that keeps moving data is never cut. Copying an object is the exception: the object storage may send
    nothing until the copy ends, so the value must be higher than the time it takes to copy the largest Parquet file.
-   The S3 client retries a request that times out (3 attempts), so a request to an object storage that does not answer
    fails after about three times `FDA_OBJSTG_SOCKET_TIMEOUT_MS`.
-   `FDA_PG_LOCK_TIMEOUT_MS` applies to every connection to a PostgreSQL datasource, including the queries of the API
    (validation and only-fresh FDAs). A query waiting for a lock is common during maintenance of the source
    (`ALTER TABLE`, `VACUUM FULL`, `TRUNCATE`), so a few minutes is a reasonable value. The validation that a refresh
    request (`PUT`) runs on strict FDAs is affected too: it returns `400 InvalidParam` with the lock timeout as cause.
    It is sent as a connection parameter, and some poolers in front of PostgreSQL (for example PgBouncer without
    `ignore_startup_parameters`) reject it.

The limits cover the known causes of a job that does not end, not every possible one. To find a job that has been
running for too long, besides the `[Jobs] Job still running, lock renewed` logs above, `GET /metrics` exposes
`fda_jobs_agenda_running_max_age_seconds`, the seconds since the oldest running job of each name started:

```
fda_jobs_agenda_running_max_age_seconds{job_name="refresh-fda-recurring"} 4200
```

It is computed from MongoDB, so it covers every Fetcher even when they run apart from the API. An alert when it grows
beyond the longest expected refresh detects a job that does not end.

---

## 7. Job Definitions Structure

Jobs are defined in:

```
src/fetcher.js
```

At this time:

```js
const defineJob = (name, handler, options) =>
    agenda.define(name, (job) => keepJobLocked(job, () => handler(job)), options);

defineJob('refresh-fda', async (job) => {
    const { fdaId, query, service } = job.attrs.data;
    await processFDAAsync(fdaId, query, service);
});
```

Notes:

-   New jobs must be registered with `defineJob` so their lock is renewed (see [Lock renewal](#lock-renewal))
-   Each job registers itself in Agenda
-   Encapsulates business logic
-   Updates FDA status in Mongo (`fetching` → `completed` / `failed`)
-   Handles errors & retries automatically via Agenda

> **Tip:** Use `async` or the `done` callback correctly to ensure job unlock. See
> [Agenda – Job Processors](https://github.com/agenda/agenda?tab=readme-ov-file#defining-job-processors).

---

## 8. Cron & Recurring Jobs

Agenda supports:

-   Human intervals (`1 minute`)
-   Cron expressions
-   One-off jobs
-   Repeating jobs

Examples:

```
"1 minute"
"5 minutes"
"0 * * * *"        // every hour
"0 0 * * *"        // daily at midnight
```

This enables:

-   Periodic FDA refresh
-   Scheduled batch jobs
-   Event-driven or time-driven workflows

Recurring configuration is stored directly in:

```
repeatInterval
```

This means:

-   Recurrence is persisted
-   Survives restarts
-   Can be modified dynamically

### Recurring Job Lifecycle

Recurring jobs are created using `agenda.create()`, configured with `repeatEvery()`, and persisted via `save()`. A
`unique()` filter prevents duplicate recurring jobs from being created for the same FDA.

---

## 9. Failure Handling & Backoff Strategies

Agenda supports automatic retry with configurable backoff:

-   **Constant:** Same delay every retry
-   **Linear:** Delay increases by a fixed amount
-   **Exponential:** Delay multiplies by factor
-   **Preset strategies:** `aggressive()`, `standard()`, `relaxed()`
-   **Custom functions:** Implement your own delay sequence
-   **Conditional retry:** Only retry for specific errors using `when()`

Example:

```js
agenda.define(
    'send-email',
    async (job) => {
        await sendEmail(job.attrs.data);
    },
    {
        backoff: agenda.backoffStrategies.standard(),
    },
);
```

> **Important:** `failCount` tracks attempts. Retry logic is per-job, not global. Repeating jobs (`every()`) will retry
> immediately if failed, then continue normal schedule.

See
[Agenda – Automatic Retry with Backoff](https://github.com/agenda/agenda?tab=readme-ov-file#automatic-retry-with-backoff).

---

## 10. API vs Fetcher Separation

### API Layer

Responsible for:

-   Validating request
-   Persisting FDA metadata
-   Scheduling Agenda job
-   Returning immediate HTTP response

It does NOT:

-   Fetch data
-   Transform data
-   Upload data

---

### Fetcher Layer (Worker)

Responsible for:

-   Polling Agenda
-   Executing jobs
-   Updating execution state
-   Handling retries
-   Managing concurrency

This separation:

-   Keeps controllers lightweight
-   Decouples HTTP from processing
-   Improves testability
-   Enables worker autoscaling
-   Enables API-only deployments

---

## 11. Execution Flow

When:

```
POST /{visibility}/fdas
PUT /{visibility}/fdas/:fdaId
```

Flow:

1. FDA metadata saved in Mongo
2. Agenda jobs scheduled:
    - `agenda.now()` for the initial fetch
    - recurring jobs created with `agenda.create()`, `repeatEvery()` and `unique()`
3. HTTP `202 Accepted` returned
4. Fetcher picks up the job
5. Mongo updated throughout lifecycle

### Query availability during first fetch

To keep early DA validation without waiting for the first asynchronous job completion:

-   FDA provisioning with `validationMode` set to `strict` performs synchronous schema introspection.
-   DA create/update validates compatibility using DuckDB `prepare` against persisted schema metadata.
-   Query execution is blocked until the first successful fetch has completed (`lastFetch` exists), returning
    `409 FDAUnavailable` beforehand.
-   After the first successful fetch, queries can still run during later `fetching` states using the last available
    parquet snapshot.

---

## 12. Observability & State Tracking

MongoDB stores:

-   FDA metadata & operational fields (`status`, `progress`, `initFetch`, `lastFetch`)
-   Agenda job metadata (`lockedAt`, `failCount`, `nextRunAt`)

This guarantees:

-   Crash recovery
-   State traceability
-   Idempotent execution
-   Observability across multiple nodes
-   Horizontal scaling safety

MongoDB is effectively the **single source of truth** for what should run, what is running, and what failed.

---

## Summary of Key Implementation Details

-   `processFDAAsync()` handles status updates (`fetching` → `completed` / `failed`)
-   Agenda locks jobs automatically; manual `isRunning` flags are unnecessary
-   Recurring jobs and cron schedules are persisted in `repeatInterval`
-   Backoff strategies handle retries in a controlled manner
-   Multiple node instances can process the same queue safely using `lockLifetime`, renewed while each job runs

## References

-   [Agenda GitHub Repository](https://github.com/agenda/agenda)
