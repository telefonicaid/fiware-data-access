# Configuration and Operational Guide

This document describes the configuration options and operational setup for **FIWARE Data Access** (FDA).  
The application is configured primarily through environment variables.

---

## Table of Contents

-   [Introduction](#introduction)
-   [Environment Variables](#environment-variables)
    -   [Environment](#environment)
    -   [Instance Roles](#instance-roles)
    -   [PostgreSQL pool and datasources](#postgresql-pool-and-datasources)
    -   [Object bucket-based storage system](#object-bucket-based-storage-system)
    -   [DuckDB](#duckdb)
    -   [MongoDB](#mongodb)
    -   [Uploads](#uploads)
    -   [Logger](#logger)
-   [Example `.env` file](#example-env-file)
-   [Health and Metrics Endpoints](#health-and-metrics-endpoints)
    -   [`GET /health`](#get-health)
    -   [`GET /metrics`](#get-metrics)
    -   [Metrics Reference Table](#metrics-reference-table)
-   [Logging and Traceability](#logging-and-traceability)
-   [Navigation](#-navigation)

---

## Introduction

`Fiware-data-access` supports configuration via a `.env` file, or in docker service in
[`docker-compose.yml`](../docker/docker-compose.yml).

To set it up:

-   Copy the provided `.env.example` file located in `src/`:

```bash
cp src/.env.example .env
```

and modify the variables in the `.env` file according to your environment.

-   Or modify environment variables in `fda` service inside [`docker-compose.yml`](../docker/docker-compose.yml).

The variables are grouped by category: **Environment**, **PostgreSQL pool**, **Object Storage**, and **MongoDB**.

---

## Environment Variables

### Environment

Variables related to the environment of the application:

| Variable          | Optional | Type   | Description                                                                                                           |
| ----------------- | -------- | ------ | --------------------------------------------------------------------------------------------------------------------- |
| `FDA_NODE_ENV`    | ✓        | string | Level of the node environment. Possible values are `development` and `production`. Value is `development` by default. |
| `FDA_SERVER_PORT` | ✓        | number | Port used by FDA server. Value is `8080` by default.                                                                  |

### Instance Roles

Variables that define which components of the application are executed by this instance:

| Variable                            | Optional | Type    | Description                                                                                                                                                                     |
| ----------------------------------- | -------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FDA_ROLE_APISERVER`                | ✓        | boolean | If `true`, the instance runs the API server to handle HTTP requests. Default `true`.                                                                                            |
| `FDA_ROLE_FETCHER`                  | ✓        | boolean | If `true`, the instance runs the fetcher responsible for regenerating and updating FDAs. Default `true`.                                                                        |
| `FDA_ROLE_SYNCQUERIES`              | ✓        | boolean | If `true`, the API instance accepts DA queries on only-fresh FDAs (`cached=false`), executed directly against the datasource. Default `false`.                                  |
| `FDA_MAX_CONCURRENT_FRESH_QUERIES`  | ✓        | number  | Maximum number of concurrent direct fresh FDA queries accepted by the API instance. Additional requests return `429 TooManyFreshQueries`. Default `5`.                          |
| `FDA_CREATE_DEFAULT_DATA_ACCESS`    | ✓        | boolean | If `true`, FDA creation also creates a built-in `defaultDataAccess` DA unless the request overrides it. Default `true`.                                                         |
| `FDA_FETCHER_HEARTBEAT_INTERVAL_MS` | ✓        | number  | Interval in milliseconds between Fetcher heartbeat logs. Each heartbeat is logged at `INFO` with the DuckDB memory state. Default `60000`. Set to `0` to disable the heartbeat. |
| `FDA_MAX_CONCURRENT_REFRESH_JOBS`   | ✓        | number  | Maximum number of concurrent refresh jobs done by fetcher. Memory consuption is incresed when concurrent refresh jobs grows. Default `1`.                                       |
| `FDA_FETCHER_BUSY_RETRY_MS`         | ✓        | integer | Delay in milliseconds before retrying a refresh that found its FDA locked by another refresh. Default `30000`.                                                                  |
| `FDA_ACCESS_FLUSH_INTERVAL_MS`      | ✓        | integer | Interval in milliseconds between MongoDB flushes of buffered FDA/DA access counters. Default `10000`; valid range is `1` to `2147483647`.                                       |
| `FDA_ON_DEMAND_WAIT_TIMEOUT_MS`     | ✓        | integer | How long a query to a lazy or `onDemand` FDA waits for its fetch before returning `409 FDAUnavailable`. Default `30000`. See [Lazy FDAs](/doc/AdvancedTopics/lazy_fdas.md).     |
| `FDA_ON_DEMAND_POLL_INTERVAL_MS`    | ✓        | integer | How often, in milliseconds, a waiting query checks the FDA in MongoDB. Default `500`.                                                                                           |
| `FDA_ON_DEMAND_RETRY_BACKOFF_MS`    | ✓        | integer | Time after a failed on-demand fetch during which queries return `503 FDAMaterializationFailed` without retrying. Default `60000`.                                               |

> Note: By default, an instance runs both roles (API server and Fetcher). You can disable one to separate
> responsibilities.

> Note: `FDA_ROLE_SYNCQUERIES` is only used by the API server role. It is recommended to enable it only in API instances
> that should allow direct fresh FDA queries.

### PostgreSQL pool and datasources

PostgreSQL connections are resolved from provisioned **datasources** per `Fiware-Service` using API routes under
`/datasources` (see API reference for CRUD operations).

Datasource payload for `type=postgres`:

```json
{
    "datasourceId": "default",
    "type": "postgres",
    "config": {
        "username": "exampleUser",
        "password": "examplePass",
        "host": "exampleHost",
        "port": 5432,
        "database": "exampleDatabase"
    }
}
```

Important behavior:

-   If a referenced datasource does not exist, FDA operations fail with `DatasourceNotFound`.
-   `datasourceId` in FDA creation is optional; if omitted, FDA uses `default`.

PostgreSQL connections opened by FDA use `application_name=fda`, which makes them identifiable in `pg_stat_activity`.
`pg_stat_statements` does not track `application_name`; to distinguish FDA query statistics there, configure the FDA
datasource with a dedicated PostgreSQL user.

#### Operational note about DatasourceNotFound

-   In normal API-only operation, datasource deletion is protected by `DatasourceInUse`, so referenced datasources
    cannot be removed through the API.
-   In practice, `DatasourceNotFound` usually appears in two situations:
    1. Legacy/inconsistent data where an FDA references a datasource that is not present in the current deployment.
    2. Out-of-band datasource removal (for example direct MongoDB changes outside the API lifecycle).

#### Postgres Pool config

Environment variables control **pool behavior**:

| Variable                         | Optional | Type   | Description                                                                                            |
| -------------------------------- | -------- | ------ | ------------------------------------------------------------------------------------------------------ |
| `FDA_PG_POOL_MAX`                | ✓        | number | Maximum number of PostgreSQL connections per process and per datasource target database. Default `10`. |
| `FDA_PG_POOL_IDLE_TIMEOUT_MS`    | ✓        | number | Milliseconds before an idle PostgreSQL pooled connection is closed. Default `10000`.                   |
| `FDA_PG_POOL_CONN_TIMEOUT_MS`    | ✓        | number | Milliseconds to wait when acquiring a PostgreSQL pooled connection before timing out. Default `5000`.  |
| `FDA_PG_POOL_DB_IDLE_TIMEOUT_MS` | ✓        | number | Milliseconds of pool inactivity before closing the whole pool for a target database. Default `300000`. |
| `FDA_PG_LOCK_TIMEOUT_MS`         | ✓        | number | Milliseconds a query waits for a lock in PostgreSQL before failing. `0` disables it. Default `0`.      |

### Object bucket-based storage system

Variabes related to the object bucket-based storage system:

| Variable                           | Optional | Type   | Description                                                                                          |
| ---------------------------------- | -------- | ------ | ---------------------------------------------------------------------------------------------------- |
| `FDA_OBJSTG_USER`                  |          | string | User to connect to the object bucket-based storage system.                                           |
| `FDA_OBJSTG_PASSWORD`              |          | string | Password to connect to the object bucket-based storage system.                                       |
| `FDA_OBJSTG_PROTOCOL`              | ✓        | string | Protocol (http or https) to connect to the object bucket-based storage system. Default value `https` |
| `FDA_OBJSTG_ENDPOINT`              |          | string | Endpoint (host and port) to connect to the object bucket-based storage system.                       |
| `FDA_OBJSTG_MAX_POOL_SIZE`         | ✓        | number | Max Pool size for connections pool for object storage. Default is 10                                 |
| `FDA_OBJSTG_EXTENSIONS_DIR`        | ✓        | string | Path to the directory to store the `duckDb` extensions. Default value `./duckdb_extensions`          |
| `FDA_OBJSTG_CONNECTION_TIMEOUT_MS` | ✓        | number | Milliseconds to connect to the object storage before failing. `0` disables it. Default `10000`.      |
| `FDA_OBJSTG_SOCKET_TIMEOUT_MS`     | ✓        | number | Milliseconds without activity in a request to the object storage before failing. Default `300000`.   |

`FDA_PG_LOCK_TIMEOUT_MS` and the object storage timeouts are explained in
[Jobs that do not end](AdvancedTopics/async_processing_and_jobs.md#jobs-that-do-not-end).

### DuckDB

Configuration variables for DuckDB runtime and temporary storage:

| Variable                                      | Optional | Type    | Description                                                                                                                                                                                                                                                                                                                                                            |
| --------------------------------------------- | -------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FDA_DUCKDB_DIR`                              | ✓        | string  | Directory used to store the DuckDB database file. Default `/tmp/duckdb`.                                                                                                                                                                                                                                                                                               |
| `FDA_DUCKDB_MEMORY_LIMIT`                     | ✓        | string  | DuckDB `memory_limit` configuration (e.g., `1.0GB`). Default `1.0GB`.                                                                                                                                                                                                                                                                                                  |
| `FDA_DUCKDB_TEMP_DIR`                         | ✓        | string  | Directory used by DuckDB for temporary files. Default `/tmp/duckdb/temp`.                                                                                                                                                                                                                                                                                              |
| `FDA_DUCKDB_MAX_TEMP_SIZE`                    | ✓        | string  | Maximum size allowed for DuckDB temp directory (e.g., `10GB`). Sorting a partitioned Parquet export (`FDA_DUCKDB_SORT_PARTITIONED_EXPORTS`) spills here the rows that do not fit in memory; how much depends on the number of rows, their width and `FDA_DUCKDB_MEMORY_LIMIT`. Default `10GB`.                                                                         |
| `FDA_DUCKDB_MAX_THREADS`                      | ✓        | number  | Maximum number of threads DuckDB can use to execute queries in parallel. Lower values reduce memory consumption and resource contention, while higher values may improve performance for complex analytical queries. Default `2`.                                                                                                                                      |
| `FDA_DUCKDB_PRESERVE_INSERTION_ORDER`         | ✓        | boolean | Controls whether DuckDB preserves the original row insertion order during query execution. Setting it to `false` can reduce memory usage and improve performance for analytical workloads where row order is not important. Default `true`.                                                                                                                            |
| `FDA_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS`        | ✓        | number  | Interval in milliseconds at which `duckdb_memory()` is sampled while a Parquet export runs, to log its memory peak. Lower values catch shorter peaks at the cost of more queries. Set to `0` to disable the peak logs. Default `250`.                                                                                                                                  |
| `FDA_DUCKDB_S3_UPLOADER_MAX_FILESIZE`         | ✓        | string  | DuckDB `s3_uploader_max_filesize` configuration. Each file uploaded to the object storage keeps a buffer of this size / 10000 in memory (never less than 5 MiB, the S3 minimum part size), which DuckDB cannot spill to disk. A file can have at most 10000 parts, so with `50GB` (5 MiB parts) each Parquet file can be up to ~52 GB. Default `50GB`.                 |
| `FDA_DUCKDB_PARTITIONED_WRITE_MAX_OPEN_FILES` | ✓        | number  | DuckDB `partitioned_write_max_open_files` configuration: the partition files a partitioned Parquet export keeps open, each with its own upload buffer. With more partitions than this, DuckDB closes files and opens new ones, so a partition can hold several Parquet files. Default `8`.                                                                             |
| `FDA_DUCKDB_SORT_PARTITIONED_EXPORTS`         | ✓        | boolean | Sort the rows by `timeColumn` before writing a partitioned Parquet export, so each partition is written in as few files as possible. It prevents thousands of small files when the source rows are not ordered by time, at the cost of a sort that may spill to `FDA_DUCKDB_TEMP_DIR`; set it to `false` when the sources are already ordered by time. Default `true`. |

### MongoDB

Variables related to MongoDB:

| Variable        | Optional | Type   | Description                                                                                                                                                                         |
| --------------- | -------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FDA_MONGO_URI` |          | string | Mongodb connection URI to connect to the `MongoDB`. More details in [MongoDb connection URI](https://www.mongodb.com/docs/drivers/node/current/connect/mongoclient/#connection-uri) |

### Uploads

Environment variables related to file uploads:

| Variable              | Optional | Type   | Description                                                                                                                                                                                                                         |
| --------------------- | -------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FDA_MAX_UPLOAD_SIZE` | ✓        | number | Maximum allowed upload size in bytes. Default `52428800` (50 MB).                                                                                                                                                                   |
| `FDA_UPLOAD_TMP_DIR`  | ✓        | string | Local directory where the API instance receives an uploaded file before copying it to object storage. The file is removed once the request is answered. It does not need to be shared with the Fetcher. Default `/tmp/fda_uploads`. |

Additional upload tuning variables:

| Variable                  | Optional | Type   | Description                                                                                               |
| ------------------------- | -------- | ------ | --------------------------------------------------------------------------------------------------------- |
| `FDA_UPLOAD_PART_SIZE_MB` | ✓        | number | Multipart upload part size in megabytes. Default `10`. Smaller values reduce per-part native buffer size. |
| `FDA_UPLOAD_QUEUE_SIZE`   | ✓        | number | Multipart upload queue size (concurrent in-flight parts). Default `1`. Lower values reduce memory usage.  |

### Logger

| Variable           | Optional | Type   | Description                                                                                      |
| ------------------ | -------- | ------ | ------------------------------------------------------------------------------------------------ |
| `FDA_LOG_LEVEL`    | ✓        | string | Value to define the log level. Possible values `INFO`, `WARN`, `ERROR`, `DEBUG`, default `INFO`. |
| `FDA_LOG_COMP`     | ✓        | string | Name of the component for the log context. Default value `FDA`                                   |
| `FDA_LOG_RES_SIZE` | ✓        | number | Size in characters of the response body showed in the logs. Default value `100`                  |

---

## Example `.env` file

```env
# NODE ENVIRONMENT
FDA_NODE_ENV=development
FDA_SERVER_PORT=8080

# Instance Roles
FDA_ROLE_APISERVER=true
FDA_ROLE_FETCHER=true
FDA_ROLE_SYNCQUERIES=true
FDA_MAX_CONCURRENT_FRESH_QUERIES=5
FDA_CREATE_DEFAULT_DATA_ACCESS=true
FDA_FETCHER_HEARTBEAT_INTERVAL_MS=60000
FDA_FETCHER_BUSY_RETRY_MS=30000
FDA_ACCESS_FLUSH_INTERVAL_MS=10000
FDA_ON_DEMAND_WAIT_TIMEOUT_MS=30000
FDA_ON_DEMAND_POLL_INTERVAL_MS=500
FDA_ON_DEMAND_RETRY_BACKOFF_MS=60000

# POSTGRESQL POOL
FDA_PG_POOL_MAX=10
FDA_PG_POOL_IDLE_TIMEOUT_MS=10000
FDA_PG_POOL_CONN_TIMEOUT_MS=5000
FDA_PG_POOL_DB_IDLE_TIMEOUT_MS=300000
FDA_PG_LOCK_TIMEOUT_MS=0

# Object Bucket-Based Storage System
FDA_OBJSTG_USER=exampleUser
FDA_OBJSTG_PASSWORD=examplePass
FDA_OBJSTG_PROTOCOL=http
FDA_OBJSTG_ENDPOINT=endpoint:port
FDA_OBJSTG_MAX_POOL_SIZE=10
FDA_OBJSTG_CONNECTION_TIMEOUT_MS=10000
FDA_OBJSTG_SOCKET_TIMEOUT_MS=300000

# MONGODB
FDA_MONGO_URI=mongodb://exampleUser:examplePassword@endpoint:port

# Uploads
FDA_MAX_UPLOAD_SIZE=52428800
FDA_UPLOAD_TMP_DIR=/tmp/fda_uploads

# Logger
FDA_LOG_LEVEL=INFO
FDA_LOG_COMP=FDA
FDA_LOG_RES_SIZE=100
```

After startup, provision datasources using the API (`POST /datasources`) before creating FDAs that depend on them.

---

## Health and Metrics Endpoints

FIWARE Data Access exposes health and telemetry endpoints intended for monitoring, container orchestration systems
(e.g., Kubernetes), load balancers, or uptime checks.

This endpoint does **not** require authentication headers and can be used to verify that the service is running.

### `GET /health`

Health endpoint with liveness and runtime summary.

**Response code**

-   `200 OK` when the service is up.

**Response payload**

```json
{
    "status": "UP",
    "timestamp": "2026-04-06T08:52:58.639Z",
    "uptimeSeconds": 544,
    "process": {
        "pid": 16768,
        "nodeVersion": "v18.20.7",
        "memory": {
            "rssBytes": 151928832,
            "heapTotalBytes": 44363776,
            "heapUsedBytes": 41261368
        }
    },
    "duckdb": {
        "memoryLimitBytes": 1000341504,
        "memoryUsedBytes": 881819648,
        "tempStorageBytes": 0,
        "memoryUsageByTagBytes": {
            "COLUMN_DATA": 712834048,
            "ALLOCATOR": 168985600
        }
    },
    "roles": {
        "apiServer": true,
        "fetcher": true,
        "syncQueries": true
    },
    "traffic": {
        "totalRequests": 11,
        "errorRequests": 5,
        "inFlightRequests": 1,
        "routesObserved": 7
    },
    "fiware": {
        "requestsWithHeaders": 11,
        "servicesObserved": 1,
        "servicePathsObserved": 3
    },
    "mongo": {
        "scrapeOk": true,
        "source": "live",
        "lastSuccessTimestamp": "2026-04-06T08:52:58.595Z",
        "fdasTotal": 2,
        "dasTotal": 1,
        "agendaJobsTotal": 0,
        "agendaJobsFailed": 0,
        "agendaJobsLocked": 0
    }
}
```

### `GET /metrics`

OpenMetrics/Prometheus telemetry endpoint.

Resource accounting is available through `GET /usage` with a required `Fiware-Service` header and optional
`Fiware-ServicePath`. The `fda_usage_*` gauges expose the same persisted figures per service and per servicePath:
`fdas`, `storage_bytes`, `storage_objects`, `storage_partitions`, `queries`, `queries_since_last_fetch`,
`last_access_timestamp_seconds`, `last_refresh_duration_seconds` and `last_refresh_bytes_fetched`. Service totals omit
the `fiware_service_path` label. Do not sum service totals and path totals together. Refresh gauges sum only the last
successful refresh of each FDA. Metrics reuse the Mongo snapshot cache (10 seconds). The existing `fda_da_queries_total`
is a per-process counter.

`FDA_ACCESS_FLUSH_INTERVAL_MS` controls access persistence (integer, 1 through 2147483647, default 10000). Queries
perform no additional Mongo writes. Failed batches are retried before newer batches; atomic FDA/DA updates and internal
per-process sequence markers prevent duplicate increments after partial failures. Flushes are serialized, and shutdown
attempts to drain the buffer before disconnecting MongoDB. Abrupt termination can lose unflushed accesses. Internal
`_accessFlushes` metadata is not exposed by the FDA API.

**Response code**

-   `200 OK` on success.
-   `406 Not Acceptable` when `Accept` does not allow `application/openmetrics-text` or `text/plain`.

**Content negotiation**

-   `application/openmetrics-text` -> `application/openmetrics-text; version=1.0.0; charset=utf-8`
-   missing `Accept`, `text/plain`, or `*/*` -> `text/plain; version=0.0.4; charset=utf-8`

**Example**

```text
# HELP fda_up Service liveness indicator (1=up).
# TYPE fda_up gauge
fda_up 1
# HELP fda_info Service build/runtime information.
# TYPE fda_info gauge
fda_info{env="production",node_version="v18.20.7",role_api_server="true",role_fetcher="true",role_sync_queries="true",version="0.3.0-next"} 1
# HELP fda_process_start_time_seconds Process start time since unix epoch in seconds.
# TYPE fda_process_start_time_seconds gauge
fda_process_start_time_seconds 1775465035
# HELP fda_uptime_seconds Process uptime in seconds.
# TYPE fda_uptime_seconds gauge
fda_uptime_seconds 587
# HELP fda_http_server_in_flight_requests Current in-flight HTTP requests.
# TYPE fda_http_server_in_flight_requests gauge
fda_http_server_in_flight_requests 1
# HELP fda_http_server_requests_total Total HTTP requests served.
# TYPE fda_http_server_requests_total counter
fda_http_server_requests_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="2xx",status_code="200"} 2
fda_http_server_requests_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="400"} 1
fda_http_server_requests_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="403"} 3
fda_http_server_requests_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="404"} 1
fda_http_server_requests_total{method="GET",route="/:visibility/fdas",status_class="2xx",status_code="200"} 1
fda_http_server_requests_total{method="GET",route="/health",status_class="2xx",status_code="200"} 1
fda_http_server_requests_total{method="POST",route="/:visibility/fdas/:fdaId/das",status_class="2xx",status_code="201"} 1
fda_http_server_requests_total{method="POST",route="/:visibility/fdas",status_class="2xx",status_code="202"} 2
# HELP fda_http_server_request_duration_ms_sum Total HTTP request latency in milliseconds.
# TYPE fda_http_server_request_duration_ms_sum counter
fda_http_server_request_duration_ms_sum{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="2xx"} 92
fda_http_server_request_duration_ms_sum{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx"} 24
fda_http_server_request_duration_ms_sum{method="GET",route="/:visibility/fdas",status_class="2xx"} 8
fda_http_server_request_duration_ms_sum{method="GET",route="/health",status_class="2xx"} 46
fda_http_server_request_duration_ms_sum{method="POST",route="/:visibility/fdas/:fdaId/das",status_class="2xx"} 24
fda_http_server_request_duration_ms_sum{method="POST",route="/:visibility/fdas",status_class="2xx"} 862
# HELP fda_http_server_request_duration_ms_count Total number of timed HTTP requests.
# TYPE fda_http_server_request_duration_ms_count counter
fda_http_server_request_duration_ms_count{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="2xx"} 2
fda_http_server_request_duration_ms_count{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx"} 5
fda_http_server_request_duration_ms_count{method="GET",route="/:visibility/fdas",status_class="2xx"} 1
fda_http_server_request_duration_ms_count{method="GET",route="/health",status_class="2xx"} 1
fda_http_server_request_duration_ms_count{method="POST",route="/:visibility/fdas/:fdaId/das",status_class="2xx"} 1
fda_http_server_request_duration_ms_count{method="POST",route="/:visibility/fdas",status_class="2xx"} 2
# HELP fda_http_server_errors_total Total HTTP requests resulting in error status codes.
# TYPE fda_http_server_errors_total counter
fda_http_server_errors_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="400"} 1
fda_http_server_errors_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="403"} 3
fda_http_server_errors_total{method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx",status_code="404"} 1
# HELP fda_tenant_requests_total Total HTTP requests carrying FIWARE tenant headers.
# TYPE fda_tenant_requests_total counter
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/other",method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx"} 1
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/public",method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx"} 1
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/servicePath",method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="2xx"} 2
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/servicePath",method="GET",route="/:visibility/fdas/:fdaId/das/:daId/data",status_class="4xx"} 3
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/servicePath",method="GET",route="/:visibility/fdas",status_class="2xx"} 1
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/servicePath",method="POST",route="/:visibility/fdas/:fdaId/das",status_class="2xx"} 1
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/servicePath",method="POST",route="/:visibility/fdas",status_class="2xx"} 2
# HELP fda_catalog_services_observed Distinct Fiware-Service values seen in traffic.
# TYPE fda_catalog_services_observed gauge
fda_catalog_services_observed 1
# HELP fda_catalog_service_paths_observed Distinct Fiware-ServicePath values seen in traffic.
# TYPE fda_catalog_service_paths_observed gauge
fda_catalog_service_paths_observed 3
# HELP fda_mongo_scrape_success Mongo operational metrics scrape status (1=ok,0=error).
# TYPE fda_mongo_scrape_success gauge
fda_mongo_scrape_success 1
# HELP fda_catalog_fdas_total Total number of FDA documents stored in MongoDB.
# TYPE fda_catalog_fdas_total gauge
fda_catalog_fdas_total 2
# HELP fda_catalog_das_total Total number of DA entries across all FDA documents.
# TYPE fda_catalog_das_total gauge
fda_catalog_das_total 1
# HELP fda_catalog_fdas_by_status Number of FDA documents by execution status.
# TYPE fda_catalog_fdas_by_status gauge
fda_catalog_fdas_by_status{status="completed"} 2
# HELP fda_catalog_fdas_by_service Number of FDA documents by fiware service and servicePath.
# TYPE fda_catalog_fdas_by_service gauge
fda_catalog_fdas_by_service{fiware_service="trantor",fiware_service_path="/servicePath"} 2
# HELP fda_jobs_agenda_total Total number of Agenda jobs stored in MongoDB.
# TYPE fda_jobs_agenda_total gauge
fda_jobs_agenda_total 0
# HELP fda_jobs_agenda_failed_total Number of Agenda jobs with failures (failCount > 0).
# TYPE fda_jobs_agenda_failed_total gauge
fda_jobs_agenda_failed_total 0
# HELP fda_jobs_agenda_locked_total Number of Agenda jobs currently locked.
# TYPE fda_jobs_agenda_locked_total gauge
fda_jobs_agenda_locked_total 0
# HELP fda_jobs_agenda_by_name Number of Agenda jobs by job name.
# TYPE fda_jobs_agenda_by_name gauge
# HELP fda_jobs_agenda_running_max_age_seconds Seconds since the oldest running Agenda job of each name started.
# TYPE fda_jobs_agenda_running_max_age_seconds gauge
# HELP fda_process_resident_memory_bytes Resident memory size in bytes.
# TYPE fda_process_resident_memory_bytes gauge
fda_process_resident_memory_bytes 152313856
# HELP fda_process_heap_total_bytes Total V8 heap size in bytes.
# TYPE fda_process_heap_total_bytes gauge
fda_process_heap_total_bytes 44888064
# HELP fda_process_heap_used_bytes Used V8 heap size in bytes.
# TYPE fda_process_heap_used_bytes gauge
fda_process_heap_used_bytes 41662472
# HELP fda_duckdb_memory_limit_bytes DuckDB memory_limit in bytes.
# TYPE fda_duckdb_memory_limit_bytes gauge
fda_duckdb_memory_limit_bytes 1000341504
# HELP fda_duckdb_memory_used_bytes Memory currently used by DuckDB in bytes.
# TYPE fda_duckdb_memory_used_bytes gauge
fda_duckdb_memory_used_bytes 881819648
# HELP fda_duckdb_temp_storage_bytes Bytes DuckDB holds in its temporary directory.
# TYPE fda_duckdb_temp_storage_bytes gauge
fda_duckdb_temp_storage_bytes 0
# HELP fda_duckdb_memory_usage_bytes Memory used by DuckDB in bytes, per allocation tag.
# TYPE fda_duckdb_memory_usage_bytes gauge
fda_duckdb_memory_usage_bytes{tag="COLUMN_DATA"} 712834048
fda_duckdb_memory_usage_bytes{tag="ALLOCATOR"} 168985600
# EOF
```

### Metrics Reference Table

The following table summarizes the main metrics exposed by `GET /metrics`, their labels, and typical operational use.

| Metric                                      | Type    | Labels                                                                                   | Purpose                                                           | Typical alert idea                          |
| ------------------------------------------- | ------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------------------------- |
| `fda_up`                                    | gauge   | none                                                                                     | Process liveness indicator (`1` when running).                    | `== 0` for 1-2 scrape intervals             |
| `fda_info`                                  | gauge   | `version`, `node_version`, `env`, `role_api_server`, `role_fetcher`, `role_sync_queries` | Static runtime/build metadata.                                    | no alert; metadata only                     |
| `fda_process_start_time_seconds`            | gauge   | none                                                                                     | Process start time in epoch seconds.                              | no alert; change detection                  |
| `fda_uptime_seconds`                        | gauge   | none                                                                                     | Process uptime.                                                   | frequent resets may indicate instability    |
| `fda_http_server_in_flight_requests`        | gauge   | none                                                                                     | Current in-flight HTTP requests.                                  | sustained high value indicates saturation   |
| `fda_http_server_requests_total`            | counter | `method`, `route`, `status_code`, `status_class`                                         | HTTP usage counter by endpoint and status.                        | sudden drop to zero or unusual distribution |
| `fda_http_server_request_duration_ms_sum`   | counter | `method`, `route`, `status_class`                                                        | Total HTTP latency in ms (sum).                                   | used with `_count` for latency SLI          |
| `fda_http_server_request_duration_ms_count` | counter | `method`, `route`, `status_class`                                                        | Number of timed HTTP requests.                                    | used with `_sum` for latency SLI            |
| `fda_http_server_errors_total`              | counter | `method`, `route`, `status_code`, `status_class`                                         | Error responses (`>= 400`).                                       | error-rate threshold by route               |
| `fda_tenant_requests_total`                 | counter | `fiware_service`, `fiware_service_path`, `method`, `route`, `status_class`               | Tenant/subservice usage breakdown.                                | unusual spikes by tenant or path            |
| `fda_catalog_services_observed`             | gauge   | none                                                                                     | Number of unique `Fiware-Service` values observed in traffic.     | no alert; cardinality watch                 |
| `fda_catalog_service_paths_observed`        | gauge   | none                                                                                     | Number of unique `Fiware-ServicePath` values observed in traffic. | no alert; cardinality watch                 |
| `fda_mongo_scrape_success`                  | gauge   | none                                                                                     | Indicates Mongo snapshot success (`1`) or failure (`0`).          | `== 0` for N consecutive scrapes            |
| `fda_catalog_fdas_total`                    | gauge   | none                                                                                     | Total FDA documents in Mongo (`fdas`).                            | sudden drops / unexpected growth            |
| `fda_catalog_das_total`                     | gauge   | none                                                                                     | Total DA entries in all FDAs.                                     | unexpected drops / growth                   |
| `fda_catalog_fdas_by_status`                | gauge   | `status`                                                                                 | FDAs grouped by execution status (`completed`, `failed`, etc.).   | high `status="failed"` ratio                |
| `fda_catalog_fdas_by_service`               | gauge   | `fiware_service`, `fiware_service_path`                                                  | FDAs by tenant/subservice from persisted catalog.                 | tenant-level drift monitoring               |
| `fda_jobs_agenda_total`                     | gauge   | none                                                                                     | Total jobs in `agendaJobs`.                                       | no alert by itself                          |
| `fda_jobs_agenda_failed_total`              | gauge   | none                                                                                     | Jobs with `failCount > 0`.                                        | increasing value over baseline              |
| `fda_jobs_agenda_locked_total`              | gauge   | none                                                                                     | Jobs currently locked (`lockedAt != null`).                       | prolonged non-zero values                   |
| `fda_jobs_agenda_by_name`                   | gauge   | `job_name`                                                                               | Job count by Agenda job name.                                     | per-job anomaly detection                   |
| `fda_process_resident_memory_bytes`         | gauge   | none                                                                                     | RSS memory usage in bytes.                                        | sustained growth / threshold                |
| `fda_process_heap_total_bytes`              | gauge   | none                                                                                     | Total V8 heap allocation.                                         | no alert by itself                          |
| `fda_process_heap_used_bytes`               | gauge   | none                                                                                     | Used V8 heap memory.                                              | sustained growth / threshold                |
| `fda_duckdb_memory_limit_bytes`             | gauge   | none                                                                                     | DuckDB `memory_limit` in bytes. Absent until DuckDB is in use.    | no alert; compare with container limit      |
| `fda_duckdb_memory_used_bytes`              | gauge   | none                                                                                     | Memory currently used by DuckDB.                                  | `used / limit` close to `1` for N scrapes   |
| `fda_duckdb_temp_storage_bytes`             | gauge   | none                                                                                     | Bytes DuckDB has spilled to its temporary directory.              | sustained non-zero values                   |
| `fda_duckdb_memory_usage_bytes`             | gauge   | `tag`                                                                                    | DuckDB memory per allocation tag (`COLUMN_DATA`, `ALLOCATOR`...). | identify which operator consumes memory     |

---

## Logging and Traceability

FIWARE Data Access generates structured logs that include context from FIWARE headers (`Fiware-Service`,
`Fiware-ServicePath`, `Fiware-Correlator`) to enable end‑to‑end tracing across requests and background jobs.

### Log Structure

All logs share a common set of fields:

| Field    | Description                                                         | Example                        |
| -------- | ------------------------------------------------------------------- | ------------------------------ |
| `time`   | ISO‑8601 timestamp (UTC).                                           | `2026-08-07T10:43:40.750Z`     |
| `lvl`    | Log level: `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL`.               | `INFO`                         |
| `corr`   | Correlation ID (from `Fiware-Correlator` header or auto‑generated). | `job-6a75b6d8274b35c6f47b367a` |
| `trans`  | Transaction ID (auto‑generated per request or job).                 | `6182670e-9489-4312-b85d...`   |
| `op`     | Operation name (e.g., HTTP route, job name).                        | `refresh-fda`                  |
| `ver`    | Application version.                                                | `1.2.0-next`                   |
| `comp`   | Component name (configurable via `FDA_LOG_COMP`).                   | `Fda`                          |
| `srv`    | FIWARE service (from `Fiware-Service` header or job data).          | `trantor`                      |
| `subsrv` | FIWARE service path (from `Fiware-ServicePath` header or job data). | `/public`                      |
| `msg`    | Human‑readable log message.                                         | `Job completed successfully`   |

> _Fiware-Correlator_: If provided, its value is used as the `corr` field. If not provided, the system automatically
> generates a UUID as the correlator to enable internal traceability. The trans field is always generated as a separate
> transaction ID.

### Context Propagation

-   **API requests**:  
    The middleware captures `Fiware-Service`, `Fiware-ServicePath`, and `Fiware-Correlator` headers (if present) and
    creates a child logger with those values. This logger is used for all logs generated during the request, including
    database and storage operations.  
    If a header is missing, the corresponding field defaults to `n/a`.

-   **Fetcher jobs**:  
    Each Agenda job defines its own child logger with `srv`, `subsrv`, `op` (job type), and a unique `corr` (job
    identifier). This ensures that all logs emitted during job execution carry the correct tenant context, making it
    easy to trace operations for a specific FDA.

### API Request Logs

Every API request produces a final log entry with the following metadata:

-   HTTP method, path, request parameters, query, body (truncated after `FDA_LOG_RES_SIZE`).
-   Response status code, message, size, and body (truncated).
-   Duration in milliseconds.
-   Client IP and User‑Agent.

Example:

```
time=2026-08-07T10:43:36.436Z | lvl=INFO | corr=n/a | trans=cfbbed00-e869-42b9-8087-a2943fa1a89f | op=n/a | ver=1.2.0-next | comp=Fda | srv=trantor | subsrv=/public | method=POST | path=/public/fdas | reqParams={"visibility":"public"} | reqQuery={} | reqBody={"id":"fda_alarms",...} | resCode=202 | resMsg=Accepted | durationMs=249 | ip=::1 | userAgent=curl/8.14.1 | resSize=38 | resBody={"id":"fda_alarms","status":"pending"} | msg=API request completed
```

### Fetcher Job Logs

Agenda jobs log their start, successful completion, and failures, including:

-   Job type (`op`: `refresh-fda`, `clean-partition`, `upload-fda`, etc.)
-   Affected FDA ID.
-   Duration.
-   Detailed error information (status, type, message, stack for 5xx errors) when a failure occurs.

Example of a successful refresh:

```
time=2026-08-07T10:43:40.750Z | lvl=DEBUG | corr=job-6a75b6d8274b35c6f47b367a | trans=6182670e-9489-4312-b85d-0743f2529a1f | op=refresh-fda | ver=1.2.0-next | comp=Fda | srv=trantor | subsrv=/public | msg=Job started: refresh-fda
...
time=2026-08-07T10:43:40.893Z | lvl=DEBUG | corr=job-6a75b6d8274b35c6f47b367a | trans=... | op=refresh-fda | ... | msg=Job completed successfully: refresh-fda
```

If a job fails, the log will include `err` with detailed context.

### Fetcher heartbeat

The Fetcher periodically logs a heartbeat message to indicate that it is alive. The interval can be configured using
`FDA_FETCHER_HEARTBEAT_INTERVAL_MS`.

Each heartbeat is logged at `INFO` and includes the DuckDB memory state when DuckDB has been initialised in the process:
`duckdbLimitBytes` (the effective `memory_limit`), `duckdbUsedBytes`, `duckdbTempBytes` (bytes spilled to the temporary
directory) and `duckdbTopTags` (the five allocation tags using the most memory). When DuckDB is not initialised yet, the
heartbeat carries no DuckDB fields.

Example:

```
time=2026-08-11T08:36:01.785Z | lvl=INFO | corr=n/a | trans=n/a | op=n/a | ver=1.2.0-next | comp=Fda | srv=n/a | subsrv=n/a | duckdbLimitBytes=1000341504 | duckdbUsedBytes=881819648 | duckdbTempBytes=0 | duckdbTopTags=[COLUMN_DATA=712834048, ALLOCATOR=168985600] | msg=[Fetcher] Heartbeat: alive
```

The heartbeat is enabled when the configured interval is greater than `0`. Set it to `0` (or a negative value) to
disable the heartbeat.

The default interval is `60000` milliseconds (1 minute).

### DuckDB memory around Parquet exports

Out of Memory errors happen in the Parquet export (`COPY ... TO PARQUET`) of fetches and uploads. DuckDB only holds
memory while that export runs and releases it as soon as it ends or fails, so the export logs its own memory figures:

-   Before the export, an `INFO` dump of `duckdb_memory()`: `msg=DuckDB memory before Parquet export` with `resultPath`,
    `duckdbLimitBytes`, `duckdbUsedBytes`, `duckdbTempBytes` and `duckdbTags` (every allocation tag in use, largest
    first, as `[TAG=bytes, ...]`). It is usually close to `0`; a higher value means another export was running at the
    same time.
-   While the export runs, `duckdb_memory()` is sampled from a separate connection every
    `FDA_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS` (default 250 ms, `0` disables it). When it ends, the highest sample is logged
    with `duckdbSamples`, `duckdbFailedSamples`, `duckdbLimitBytes`, `duckdbPeakUsedBytes`, `duckdbPeakTempBytes` and
    `duckdbPeakTags`: at `INFO` as `msg=DuckDB memory peak during Parquet export` when it succeeds, and at `WARN` as
    `msg=DuckDB memory peak during failed Parquet export` when it fails, just before the `Job failed` error and under
    the same `corr=job-...`.

Example of a refresh that fails with a 256 MB limit (3 million rows partitioned by day):

```
... | lvl=WARN | corr=job-6ad62f836e78b23f45af0754 | ... | op=refresh-fda | ... | resultPath=trantor/tmp/public/mem_demo.parquet | duckdbSamples=7 | duckdbFailedSamples=0 | duckdbLimitBytes=255957402 | duckdbPeakUsedBytes=252164170 | duckdbPeakTempBytes=30015488 | duckdbPeakTags=[EXTENSION=160432128, COLUMN_DATA=57409536, CSV_READER=32002048, ALLOCATOR=2320384] | msg=DuckDB memory peak during failed Parquet export
```

How to read it:

-   `duckdbPeakUsedBytes` close to `duckdbLimitBytes` means the export hit `FDA_DUCKDB_MEMORY_LIMIT`. Successful exports
    log their peak too, which tells how much headroom the current limit leaves.
-   `EXTENSION` is the memory of the `httpfs` S3 uploads. It cannot be spilled to disk: each file being uploaded keeps
    one upload part in memory, of `FDA_DUCKDB_S3_UPLOADER_MAX_FILESIZE / 10000` bytes. A partitioned export uploads one
    file per open partition, so

    `EXTENSION ≈ min(partitions written, FDA_DUCKDB_PARTITIONED_WRITE_MAX_OPEN_FILES) × FDA_DUCKDB_S3_UPLOADER_MAX_FILESIZE / 10000`

    With the defaults (`50GB` and `8`) this is about 40 MB. With DuckDB's own defaults (`800GB` and `100`), exporting 3
    million rows partitioned by day over 35 days kept 35 parts of 80 MB alive and failed with a 1 GB limit; with `50GB`
    and `8` the same export completed with 128 MB. When `EXTENSION` dominates, raising `FDA_DUCKDB_MEMORY_LIMIT` helps
    little; lower these two settings instead.

-   A non-zero `duckdbFailedSamples` means DuckDB had no memory left even for the sampling query: it was at the limit.
-   A non-zero `duckdbPeakTempBytes` means DuckDB spilled to disk, for example while sorting a partitioned export that
    does not fit in memory. Check `FDA_DUCKDB_MAX_TEMP_SIZE` and the free space in `FDA_DUCKDB_TEMP_DIR`.
-   Sampling may miss the exact peak of a very short allocation. The DuckDB error message reports the usage at the
    moment of the failure, for example `(204.0 MiB/244.1 MiB used)`.

When the temporary Parquet files of an FDA are removed, after a failed fetch or when the FDA is deleted, an `INFO` line
`Cleaning temporary files in S3` with `bucket` and `tmpPath` is logged.

### Observability and Deployment Considerations

-   **stdout/stderr**:  
    The application writes all logs to `stdout` (and `stderr` for errors). Ensure that your deployment environment
    (e.g., Kubernetes, systemd, Docker) captures these streams and forwards them to your centralised logging system
    (ELK, Loki, CloudWatch, etc.). No additional configuration is required inside the application.

-   **Correlation**:  
    Use the `trans` field to correlate logs from a single API request across different components. Use the `corr` field
    to correlate logs from a single job execution. For tracking a complete user operation that spans both an API request
    and a background job (e.g., FDA creation with caching), look for common fields like `fdaId`, `srv`, and `subsrv`.

-   **Log level**:  
    Set `FDA_LOG_LEVEL` to `DEBUG` during troubleshooting to get detailed operational logs, but use `INFO` or higher in
    production to avoid excessive log volume. To change the level of a running API process without a restart, use
    `GET /logLevel` or `GET /admin/log` to read it and `POST /logLevel` or `PUT /admin/log?level=DEBUG` to change it.
    The `/admin/log` endpoints use the request format of other FIWARE components for compatibility. These endpoints are
    unauthenticated and must be restricted in the deployment. The change only affects the process receiving the request,
    not a separate Fetcher, and is lost on restart. HTTP requests and background jobs already running keep their
    previous level. See [Log Level Endpoint](/doc/03_api.md#log-level-endpoint).

---

## 🧭 Navigation

-   [⬅️ Previous: Architecture](/doc/02_architecture.md)
-   [🏠 Main index](../README.md#documentation)
-   [➡️ Next: Advanced Topics](/doc/05_advanced_topics.md)
