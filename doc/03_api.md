# Fiware Data Access API Reference

## Table of Contents

-   [Introduction](#introduction)
    -   [Interactive API documentation (Swagger UI)](#interactive-api-documentation-swagger-ui)
-   [Error Responses](#error-responses)
-   [API Routes](#api-routes)
    -   [Health Endpoint](#health-endpoint)
        -   [Health Check `GET /health`](#health-check-get-health)
    -   [Metrics Endpoint](#metrics-endpoint)
        -   [Retrieve metrics `GET /metrics`](#retrieve-metrics-get-metrics)
    -   [Log Level Endpoint](#log-level-endpoint)
        -   [Get log level `GET /logLevel`](#get-log-level-get-loglevel)
        -   [Change log level `POST /logLevel`](#change-log-level-post-loglevel)
        -   [Get log level `GET /admin/log`](#get-log-level-get-adminlog)
        -   [Change log level `PUT /admin/log`](#change-log-level-put-adminlog)
    -   [Resource Accounting](#resource-accounting)
    -   [Datasource payload datamodel](#datasource-payload-datamodel)
    -   [Datasources operations](#datasources-operations)
        -   [List Datasources](#list-datasources-get-datasources)
        -   [Create Datasource](#create-datasource-post-datasources)
        -   [Get Datasource](#get-datasource-get-datasourcesdatasourceid)
        -   [Update Datasource](#update-datasource-put-datasourcesdatasourceid)
        -   [Delete Datasource](#delete-datasource-delete-datasourcesdatasourceid)
    -   [FDA payload datamodel](#fda-payload-datamodel)
    -   [FDAs operations](#fdas-operations)
        -   [List FDAs](#list-fdas-get-visibilityfdas)
        -   [Create FDA](#create-fda-post-visibilityfdas)
        -   [Upload FDA](#upload-fda-post-visibilityfdasupload)
        -   [Get FDA](#get-fda-get-visibilityfdasfdaid)
        -   [Regenerate FDA](#regenerate-fda-put-visibilityfdasfdaid)
        -   [Delete FDA](#delete-fda-delete-visibilityfdasfdaid)
    -   [DA payload datamodel](#da-payload-datamodel)
    -   [DAs operations](#das-operations)
        -   [List DAs](#list-das-get-visibilityfdasfdaiddas)
        -   [Create DA](#create-da-post-visibilityfdasfdaiddas)
        -   [Get DA](#get-da-get-visibilityfdasfdaiddasdaid)
        -   [Update DA](#update-da-put-visibilityfdasfdaiddasdaid)
        -   [Delete DA](#delete-da-delete-visibilityfdasfdaiddasdaid)
    -   [Data operations](#data-operations)
        -   [Data Access query](#data-access-query-get-visibilityfdasfdaiddasdaiddata)
        -   [Query (Pentaho CDA legacy support)](#query-plugincdaapidoquery-pentaho-cda-legacy-support)
-   [Navigation](#-navigation)

## Resource Accounting

`GET /{visibility}/fdas/{fdaId}` includes these read-only fields:

```json
{
    "createdAt": "2026-10-01T09:20:05.120Z",
    "storage": { "bytes": 18734211, "objects": 365, "partitions": 365, "measuredAt": "2026-10-01T09:20:11.000Z" },
    "access": { "count": 42, "sinceLastFetch": 3, "lastAccessAt": "2026-10-01T09:31:02.000Z" },
    "lastRefresh": { "durationMs": 1200, "bytesFetched": 25000000 }
}
```

Each DA also exposes `access`. Cached JSON, streaming and CDA queries are counted once after successful statement
execution; fresh source queries are not counted. Streaming queries count when execution starts, even if the client later
disconnects. `sinceLastFetch` resets on a successful fetch or upload, not on `clean-partition`; delayed accesses from an
older refresh still increase `count`, but not `sinceLastFetch`. Failed refreshes retain the previous refresh cost and
counters. Editing or regenerating a DA preserves its counters.

Storage is measured after fetch, upload and partition cleanup. It excludes staging CSV and `tmp/` objects. `partitions`
counts distinct partition folders, or zero for a non-partitioned FDA. `bytesFetched` counts the extracted CSV bytes
including the header for PostgreSQL and MongoDB, and original file bytes for uploads; it is not the compressed Parquet
size or the database wire-protocol traffic. Duration covers the complete refresh.

`GET /usage` requires `Fiware-Service`. It returns `service` totals and `byServicePath`; when `Fiware-ServicePath` is
provided, it returns `service` and `servicePath` totals instead. Each scope contains `fdas`, `bytes`, `objects`,
`partitions`, `queries`, `sinceLastFetch`, `lastAccessAt`, `refreshDurationMs` and `refreshBytesFetched`. Refresh
figures sum the last successful refresh of each FDA, not all historical refreshes. Empty scopes return zero counts and
`lastAccessAt: null`. No quotas or limits are enforced.

Access totals are eventually consistent, flushed every `FDA_ACCESS_FLUSH_INTERVAL_MS` (default: 10000). Legacy FDAs
without accounting fields contribute zero until measured or accessed; their original creation time cannot be
reconstructed. Measurement failures leave the previous `storage.measuredAt` unchanged.

## Introduction

This document describes the API used by the FIWARE Data Access component.

This API is inspired in RESTful principles and we have two different resource types:

-   **fdas**: corresponding to a "raw" fda, fetched from DB and corresponding to a Parquet file in the object
    bucket-based storage system.
-   **data accesses (das)**: corresponding to particular query over a fda

There is a dependency relationship between the two types, as the _das_ belongs to a given _fda_.

The datamodel associated to this API (i.e. how fdas and das are modeled in MongoDB) is out of the scope of this
document.

Aditionally all the API routes described in this document are included in a [Postman collection](./postman/README.md) to
ease the use of the app.

### Interactive API documentation (Swagger UI)

Besides this Markdown reference, the API is described by an [OpenAPI 3.0](https://swagger.io/specification/) document
generated at startup by [`swagger-jsdoc`](https://github.com/Surnet/swagger-jsdoc) from `@swagger` JSDoc annotations
placed directly above each route handler in `src/routes/*.js`, plus shared schemas/parameters/responses declared in
`src/lib/openapiComponents.js`. This is a **code-first** setup: the OpenAPI contract lives next to the route it
documents and is rebuilt from that source on every server start, so it cannot drift into a separately-maintained file.
The generated document is served by the running FDA instance itself:

-   `GET /api-docs` — interactive [Swagger UI](https://swagger.io/tools/swagger-ui/), which lets you browse every route,
    inspect request/response schemas and try out requests directly against the running instance.
-   `GET /api-docs.json` — the raw OpenAPI document in JSON, useful to import the API into tools such as Postman or
    Insomnia, or to feed API client/server code generators.

Both routes do not require the `Fiware-Service` header and are served whenever the API server role is enabled.

When adding or changing a route, update the `@swagger` block above its handler (and, for new shared shapes, add a
schema/parameter/response to `src/lib/openapiComponents.js`) in the same change — that block is the single source of
truth for both the interactive docs and the raw spec.

## Error responses

FDA uses HTTP status codes and specific error codes to communicate the result of API operations. When an error occurs,
the API returns a JSON response with detailed information about what went wrong.

### Error response format

All error responses follow this structure:

```json
{
    "error": "ErrorCode",
    "description": "Detailed description of the error"
}
```

**Fields:**

-   `error` (required, string): A machine-readable error code that identifies the type of error.
-   `description` (optional, string): Additional human-readable information about the error. The exact wording may vary
    between FDA versions.

### HTTP status codes

| Code | Status                 | Error Code                       | Cause                                                                                                                                                                                                                                                                                                              |
| ---- | ---------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 400  | Bad Request            | `BadRequest`                     | Missing or invalid values in request body, headers, or query parameters. `Fiware-Service`, `Fiware-ServicePath`, and `visibility` (path segment) are required for all operations.                                                                                                                                  |
| 400  | Bad Request            | `BadRequest`                     | Invalid or unsupported query fields were provided (for example, using `fresh` in `GET /{visibility}/fdas/{fdaId}/das/{daId}/data`).                                                                                                                                                                                |
| 400  | Bad Request            | `UnsupportedOutputType`          | SQL output (`outputType=sql` or `Accept: application/sql`) was requested on a cached FDA or on an only-fresh MongoDB FDA. See [SQL output](/doc/AdvancedTopics/sql_output.md).                                                                                                                                     |
| 400  | Bad Request            | `InvalidVisibility`              | The `visibility` path segment is not one of the allowed values (`public`, `private`).                                                                                                                                                                                                                              |
| 400  | Bad Request            | `InvalidServicePath`             | The `Fiware-ServicePath` header value is not a valid non-root absolute path (e.g. `/servicePath/site`). The root path `/` is not allowed.                                                                                                                                                                          |
| 400  | Bad Request            | `InvalidQueryParam`              | Some of the params in the request don't comply with the [params](#da-params) array restrictions.                                                                                                                                                                                                                   |
| 400  | Bad Request            | `PartitionError`                 | Some of the params related to the creation of the parquet partition don't comply with the [object storage configuration](#object-storage-configuration-objstgconf) requirements.                                                                                                                                   |
| 400  | Bad Request            | `CleaningError`                  | Trying to remove a non partitioned FDA or incorrect value in the [delete interval key](#refresh-policy-object).                                                                                                                                                                                                    |
| 400  | Bad Request            | `InvalidParam`                   | [Time column is not present](/doc/05_advanced_topics.md#time-column-behavior) in the SELECT clause of the FDA query.                                                                                                                                                                                               |
| 403  | Forbidden              | `VisibilityMismatch`             | The FDA exists but was created under a different `visibility`. Cannot access a private FDA through a public route and vice-versa.                                                                                                                                                                                  |
| 404  | Not Found              | `FDANotFound`                    | The requested FDA was not found.                                                                                                                                                                                                                                                                                   |
| 404  | Not Found              | `DaNotFound`                     | The requested Data Access (DA) was not found.                                                                                                                                                                                                                                                                      |
| 404  | Not Found              | `DatasourceNotFound`             | The requested datasource does not exist for the provided `Fiware-Service` (for example during FDA creation, or when resolving datasource credentials for existing FDA operations). See [Operational note about DatasourceNotFound](/doc/04_config_operational_guide.md#operational-note-about-datasourcenotfound). |
| 406  | Not Acceptable         | `NotAcceptable`                  | `Accept` header does not allow any supported response format (`application/json`, `application/x-ndjson`, `text/csv`, `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`, `application/vnd.fiware.cda+json`, `application/sql`).                                                                  |
| 409  | Conflict               | `DuplicatedKey`                  | The resource already exists in the database. Attempting to create a duplicate resource.                                                                                                                                                                                                                            |
| 409  | Conflict               | `FDAUnavailable`                 | FDA `exampleId` is not queryable yet because the first fetch has not completed, or a lazy/`onDemand` FDA is still being fetched after `FDA_ON_DEMAND_WAIT_TIMEOUT_MS`.                                                                                                                                             |
| 409  | Conflict               | `FDAProcessing`                  | Attempted to delete an FDA while it is being processed (status other than `completed` or `failed`). Retry once the fetch finishes.                                                                                                                                                                                 |
| 409  | Conflict               | `FDAOnlyFresh`                   | The FDA was created with `cached=false` and does not support the operation: Parquet regeneration, custom DAs on a MongoDB FDA, or changing its fixed `defaultDataAccess`.                                                                                                                                          |
| 409  | Conflict               | `FDAOnlyFresh`                   | The FDA was created with `cached=false`, so it does not allow DAs nor cached DA queries.                                                                                                                                                                                                                           |
| 409  | Conflict               | `FDAUploadNotRegenerable`        | The FDA was created from an uploaded file, so it has no source query to regenerate it from. `PUT /{visibility}/fdas/{fdaId}` on it only stores the body values.                                                                                                                                                    |
| 409  | Conflict               | `RequestStyleConflict`           | The request mixes query-style context (`service`, `servicePath` in query params) with legacy `Fiware-Service`/`Fiware-ServicePath` headers in the same data-query URL. Use only one style per request.                                                                                                             |
| 409  | Conflict               | `DatasourceInUse`                | Attempted to delete a datasource that is currently referenced by one or more FDAs in the same `Fiware-Service`.                                                                                                                                                                                                    |
| 429  | Too Many Requests      | `TooManyFreshQueries`            | The number of concurrent direct fresh FDA queries exceeded `FDA_MAX_CONCURRENT_FRESH_QUERIES`.                                                                                                                                                                                                                     |
| 500  | Internal Server Error  | `S3ServerError`                  | An error occurred in the S3 object storage component.                                                                                                                                                                                                                                                              |
| 500  | Internal Server Error  | `DuckDBServerError`              | An error occurred in the DuckDB component.                                                                                                                                                                                                                                                                         |
| 500  | Internal Server Error  | `MongoDBServerError`             | An error occurred in the MongoDB component.                                                                                                                                                                                                                                                                        |
| 400  | Bad Request            | `UnsupportedDatasourceType`      | The referenced datasource type is not supported by the operation (supported types are `postgres` and `mongodb`).                                                                                                                                                                                                   |
| 400  | Bad Request            | `InvalidMongoFDAContract`        | Invalid Mongo-specific FDA payload. Mongo FDAs require a Mongo query definition inside `query`.                                                                                                                                                                                                                    |
| 500  | Internal Server Error  | `DefaultDataAccessCreationError` | Creation of the automatic `defaultDataAccess` failed during `POST /fdas`. FDA provisioning is rolled back atomically (bootstrap objects and the FDA metadata document are removed). See [Default Data Access](AdvancedTopics/default_data_access.md#atomic-behavior).                                              |
| 413  | Payload Too Large      | `PayloadTooLarge`                | Uploaded file exceeds configured `FDA_MAX_UPLOAD_SIZE` limit (50 MB by default).                                                                                                                                                                                                                                   |
| 415  | Unsupported Media Type | `UnsupportedMediaType`           | Upload file is not CSV/XLS/XLSX, or does not pass extension/MIME validation in upload endpoint.                                                                                                                                                                                                                    |
| 503  | Service Unavailable    | `UploadError`                    | Connection error with the PostgreSQL database component.                                                                                                                                                                                                                                                           |
| 503  | Service Unavailable    | `SyncQueriesDisabled`            | A direct FDA query was sent but the API instance is running with `FDA_ROLE_SYNCQUERIES=false`.                                                                                                                                                                                                                     |
| 503  | Service Unavailable    | `MongoConnectionError`           | Connection error with the MongoDB component.                                                                                                                                                                                                                                                                       |
| 503  | Service Unavailable    | `FDAMaterializationFailed`       | The fetch triggered by a query to a lazy or `onDemand` FDA failed, or failed less than `FDA_ON_DEMAND_RETRY_BACKOFF_MS` ago. See [Lazy FDAs](AdvancedTopics/lazy_fdas.md).                                                                                                                                         |
| 507  | Insufficient Storage   | `StorageQuotaExceeded`           | The object storage rejected a write because the bucket of the `Fiware-Service` reached its quota. See [Storage quotas](AdvancedTopics/storage_quotas.md). Fetches run in the background, so for them the error is reported in the `error` field of the FDA, which ends in `failed`.                                |

### Common error scenarios

#### Missing required headers

When required headers (`Fiware-Service` or `Fiware-ServicePath`) are not provided:

**Request:**

```bash
curl -i http://localhost:8080/public/fdas
```

**Response (400):**

```json
{
    "error": "BadRequest",
    "description": "Missing params in the request"
}
```

#### Missing required query parameters

When required query parameters are missing from the request:

**Request:**

```bash
curl -i http://localhost:8080/public/fdas/fda1/das/da1/data \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

**Response (400):**

```json
{
    "error": "BadRequest",
    "description": "Missing params in the request"
}
```

#### Missing required body fields

When required fields are missing from the request payload:

**Request:**

```bash
curl -i -X POST http://localhost:8080/public/fdas \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "fda01"
  }'
```

**Response (400):**

```json
{
    "error": "BadRequest",
    "description": "Missing params in the request"
}
```

#### Adding invalid body fields

If any field not explicitly allowed for the operation (including read-only or operational fields) is included in the
request body, the request will be rejected with:

-   **400 BadRequest**
-   `Invalid fields in request body, check your request`

**Request:**

```bash
curl -i -X PUT http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "query": "SELECT * LIMIT 5",
    "description": "Invalid DA",
    "foo": "bar"
  }'
```

**Response (400):**

```json
{
    "error": "BadRequest",
    "description": "Invalid fields in request body, check your request"
}
```

#### Resource not found (FDA)

When requesting an FDA that doesn't exist:

**Request:**

```bash
curl -i http://localhost:8080/public/fdas/nonexistent \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

**Response (404):**

```json
{
    "error": "FDANotFound",
    "description": "FDA nonexistent not found in service trantor"
}
```

#### Resource not found (DA)

When requesting a Data Access that doesn't exist:

**Request:**

```bash
curl -i http://localhost:8080/public/fdas/fda_alarms/das/nonexistent-da \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

**Response (404):**

```json
{
    "error": "DaNotFound",
    "description": "DA nonexistent-da not found in FDA fda_alarms and service trantor."
}
```

#### Duplicate resource

When attempting to create a resource that already exists:

**Request:**

```bash
curl -i -X POST http://localhost:8080/public/fdas \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "fda_alarms",
    "query": "SELECT * FROM public.alarms",
    "description": "Intento duplicado"
  }'
```

**Response (409):**

```json
{
    "error": "DuplicatedKey",
    {"description":"FDA with id fda_alarms and trantor already exists: MongoServerError: E11000 duplicate key error collection: fiware-data-access.fdas index: fdaId_1_service_1 dup key: { fdaId: \"fda_alarms\", service: \"trantor\" }"}
}
```

#### Database connection error

When a connection error occurs with a backend service:

**Request:**

```bash
curl -i -X POST http://localhost:8080/public/fdas \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "fda_test",
    "query": "SELECT * FROM public.nonexistent_table",
    "description": "Test"
  }'
```

**Response (503) - Bucket does not exist:**

```json
{
    "error": "UploadError",
    "description": "Error uploading FDA to object storage: The specified bucket does not exist"
}
```

**Response (503) - Invalid SQL column:**

```json
{
    "error": "UploadError",
    "description": "Error uploading FDA to object storage: column \"severity\" does not exist"
}
```

#### Internal server error

When an unexpected error occurs during request processing:

**Response (500):**

```json
{
    "error": "S3ServerError",
    "description": "Error accessing S3 object storage"
}
```

#### Configuration errors

**SSL/TLS Protocol Error** - When MinIO is configured to use HTTPS but the client uses HTTP:

**Request:**

```bash
curl -i -X POST http://localhost:8080/public/fdas \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "fda_alarms",
    "query": "SELECT * FROM public.alarms"
  }'
```

**Response (503):**

```json
{
    "error": "UploadError",
    "description": "Error uploading FDA to object storage: write EPROTO 00AD771738720000:error:0A0000C6:SSL routines:tls_get_more_records:packet length too long:../deps/openssl/openssl/ssl/record/methods/tls_common.c:662:\n"
}
```

**Solution:** Ensure the `FDA_OBJSTG_PROTOCOL` environment variable is set to `http` when using local MinIO.

### Important notes on error handling

1. **HTTP Status Code**: Always check the HTTP status code first to determine if the request was successful.

2. **Error codes are machine-readable**: The `error` field contains a standardized code that can be used for
   programmatic error handling.

3. **Descriptions vary**: The `description` field provides human-readable details that may vary between API versions. Do
   not rely on exact wording for programmatic logic.

4. **Fiware-Service header is mandatory**: All requests must include this header. Missing it will always result in a
   `400 BadRequest` error.

5. **SQL injection protection**: Column names with special characters (like `__SEVERITY__`) must be quoted in SQL
   queries to avoid errors.

6. **Bucket existence**: The S3 bucket name must match the `Fiware-Service` header value and must exist before creating
   FDAs.

## API Routes

### Health Endpoint

This endpoint allows checking whether the FIWARE Data Access service is running.

It does not require the `Fiware-Service` header and is intended for monitoring purposes.

---

#### Health Check `GET /health`

Returns the operational status of the service plus runtime and traffic context useful for operations.

**Request headers**

None required.

**Response code**

-   `200 OK` — Service is running.

**Response payload**

```json
{
    "status": "UP",
    "timestamp": "2026-02-16T10:15:30.123Z",
    "uptimeSeconds": 154,
    "process": {
        "pid": 3210,
        "nodeVersion": "v24.0.0",
        "memory": {
            "rssBytes": 85422080,
            "heapTotalBytes": 33230848,
            "heapUsedBytes": 19459968
        }
    },
    "roles": {
        "apiServer": true,
        "fetcher": true,
        "syncQueries": false
    },
    "traffic": {
        "totalRequests": 105,
        "errorRequests": 3,
        "inFlightRequests": 0,
        "routesObserved": 8
    },
    "fiware": {
        "requestsWithHeaders": 98,
        "servicesObserved": 3,
        "servicePathsObserved": 4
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

### Metrics Endpoint

The service exposes a telemetry endpoint compatible with Prometheus text format and OpenMetrics content negotiation.

#### Retrieve metrics `GET /metrics`

**Request headers**

-   Optional `Accept` header.

**Response code**

-   `200 OK` if successful.
-   `406 Not Acceptable` if the `Accept` header does not include a supported format.

**Response content-type**

-   If `Accept` contains `application/openmetrics-text`, response content-type is
    `application/openmetrics-text; version=1.0.0; charset=utf-8`.
-   If `Accept` is missing or supports `text/plain` (explicitly or through `*/*`), response content-type is
    `text/plain; version=0.0.4; charset=utf-8`.

**Response payload**

OpenMetrics-compatible plain text, including HELP/TYPE metadata, e.g.:

```text
# HELP fda_up Service liveness indicator (1=up).
# TYPE fda_up gauge
fda_up 1
# HELP fda_http_server_requests_total Total HTTP requests served.
# TYPE fda_http_server_requests_total counter
fda_http_server_requests_total{method="GET",route="/health",status_class="2xx",status_code="200"} 4
# HELP fda_tenant_requests_total Total HTTP requests carrying FIWARE tenant headers.
# TYPE fda_tenant_requests_total counter
fda_tenant_requests_total{fiware_service="trantor",fiware_service_path="/",method="GET",route="/:visibility/fdas",status_class="2xx"} 8
# HELP fda_catalog_fdas_by_service Number of FDA documents by fiware service and servicePath.
# TYPE fda_catalog_fdas_by_service gauge
fda_catalog_fdas_by_service{fiware_service="trantor",fiware_service_path="/"} 12
# HELP fda_jobs_agenda_total Total number of Agenda jobs stored in MongoDB.
# TYPE fda_jobs_agenda_total gauge
fda_jobs_agenda_total 7
...
# EOF
```

### Log Level Endpoint

These endpoints read and change the log level of the running FDA process, so it can be raised to `DEBUG` for a diagnosis
and lowered again without a restart. They do not require the `Fiware-Service` header and, like `/health` and `/metrics`,
are meant for operators: FDA does not authenticate them, so restrict who can reach them in the deployment (for example,
do not expose them through the public ingress).

The level starts as `FDA_LOG_LEVEL`. A change:

-   applies only to the process that serves the request. With several API replicas behind a load balancer, send the
    request to each replica. It does not change the level of a Fetcher running in a separate process. A process that
    runs only the Fetcher role (`FDA_ROLE_APISERVER=false`) has no HTTP server, so its level can only be set with
    `FDA_LOG_LEVEL`.
-   applies to subsequent HTTP requests and background jobs. HTTP requests and jobs already running keep the level they
    started with until they end.
-   is not persisted: after a restart the process uses `FDA_LOG_LEVEL` again.

#### Get log level `GET /logLevel`

**Response code**

-   `200 OK`

**Response payload**

```json
{
    "level": "INFO"
}
```

#### Change log level `POST /logLevel`

**Request payload**

```json
{
    "level": "debug"
}
```

`level` is one of `INFO`, `WARN`, `ERROR`, `DEBUG`, case insensitive.

**Response code**

-   `200 OK` — the level has been changed.
-   `400 Bad Request` — `level` is missing, is not a string or is not a supported level. The level does not change.

**Response payload**

The level in use after the change, in upper case:

```json
{
    "level": "DEBUG"
}
```

Error example:

```json
{
    "error": "BadRequest",
    "description": "Invalid log level \"verbose\". Allowed values (case insensitive): INFO, WARN, ERROR, DEBUG."
}
```

The change is logged as `Log level changed from INFO to DEBUG` at `INFO` level, so it is visible when the new level is
`INFO` or `DEBUG`. When the level is raised to `WARN` or `ERROR` from `INFO` or `DEBUG`, the `API request completed`
line of the request, written with the previous level, records it. Changes from `WARN` or `ERROR` to either of those
levels are not logged.

#### Get log level `GET /admin/log`

For compatibility with the request format used by other FIWARE components, the current level can also be retrieved with:

```bash
curl -i -X GET 'http://localhost:8080/admin/log'
```

The response code and JSON payload are the same as for `GET /logLevel`.

#### Change log level `PUT /admin/log`

For compatibility with the request format used by other FIWARE components, the level can also be supplied as a query
parameter:

```bash
curl -i -X PUT 'http://localhost:8080/admin/log?level=DEBUG'
```

The accepted levels, response payload and error handling are the same as for `POST /logLevel`. A missing, repeated,
empty or unsupported `level` is rejected with `400 Bad Request` and leaves the current level unchanged.

### Datasource payload datamodel

A datasource is represented by a JSON object with the following fields:

| Parameter      | Optional | Type           | Description                                                                                                                                                                      |
| -------------- | -------- | -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `datasourceId` | ✓        | string or null | Datasource identifier, unique within a given `Fiware-Service`. `null` means that the FDA does not use a datasource, as is the case for FDAs created from uploaded tabular files. |
| `type`         |          | string         | Datasource type. Currently supported: `postgres`, `mongodb`.                                                                                                                     |
| `config`       |          | object         | Datasource connection configuration. For `postgres`: `username`, `password`, `host`, `port`, `database`. For `mongodb`: `uri`, `database`.                                       |

### Datasources operations

Datasource operations are scoped by `Fiware-Service` header.

#### List Datasources `GET /datasources`

Returns all datasources for the provided `Fiware-Service`.

_**Request path parameters**_

None.

_**Request query parameters**_

None.

_**Request headers**_

| Header           | Optional | Description                                                          | Example   |
| ---------------- | -------- | -------------------------------------------------------------------- | --------- |
| `Fiware-Service` |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor` |

_**Request payload**_

None.

_**Response code**_

-   Successful operation uses `200 OK`.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses).

_**Response headers**_

Successful operations return `Content-Type: application/json`.

_**Response payload**_

Array of datasource objects.

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/datasources \
  -H "Fiware-Service: trantor"
```

_**Example Response:**_

```json
[
    {
        "datasourceId": "default",
        "type": "postgres",
        "config": {
            "username": "postgres",
            "password": "postgres",
            "host": "localhost",
            "port": 5432,
            "database": "trantor"
        }
    }
]
```

#### Create Datasource `POST /datasources`

Creates a datasource for the provided `Fiware-Service`.

_**Request path parameters**_

None.

_**Request query parameters**_

None.

_**Request headers**_

| Header           | Optional | Description                                                          | Example            |
| ---------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Content-Type`   |          | MIME type. Required to be `application/json`.                        | `application/json` |
| `Fiware-Service` |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |

_**Request payload**_

JSON object following [Datasource payload datamodel](#datasource-payload-datamodel).

Required body fields: `type`, `config`. `datasourceId` is optional and defaults to `"default"` when not provided.

Datasource creation validates the connection before persisting the datasource.

Validation is datasource-specific:

-   `postgres`: validates by opening a PostgreSQL connection.
-   `mongodb`: validates by opening a MongoDB connection.

_**Response code**_

-   Successful operation uses 204 No Content
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses).

_**Response headers**_

None.

_**Response payload**_

None.

_**Example Request:**_

```bash
curl -i -X POST http://localhost:8080/datasources \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -d '{
        "type": "postgres",
        "config": {
            "username": "postgres",
            "password": "postgres",
            "host": "localhost",
            "port": 5432,
            "database": "trantor"
        }
    }'
```

_**Example Request (MongoDB datasource):**_

```bash
curl -i -X POST http://localhost:8080/datasources \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -d '{
        "datasourceId": "mongo-default",
        "type": "mongodb",
        "config": {
            "uri": "mongodb://localhost:27017",
            "database": "trantor"
        }
    }'
```

#### Get Datasource `GET /datasources/{datasourceId}`

Returns one datasource from the provided `Fiware-Service`.

_**Request path parameters**_

| Parameter      | Optional | Description                               | Example   |
| -------------- | -------- | ----------------------------------------- | --------- |
| `datasourceId` |          | Datasource identifier within the service. | `default` |

_**Request query parameters**_

None.

_**Request headers**_

| Header           | Optional | Description                                                          | Example   |
| ---------------- | -------- | -------------------------------------------------------------------- | --------- |
| `Fiware-Service` |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor` |

_**Request payload**_

None.

_**Response code**_

-   Successful operation uses `200 OK`.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses).

_**Response headers**_

Successful operations return `Content-Type: application/json`.

_**Response payload**_

Datasource object.

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/datasources/default \
    -H "Fiware-Service: trantor"
```

#### Update Datasource `PUT /datasources/{datasourceId}`

Updates one datasource from the provided `Fiware-Service`.

_**Request path parameters**_

| Parameter      | Optional | Description                               | Example   |
| -------------- | -------- | ----------------------------------------- | --------- |
| `datasourceId` |          | Datasource identifier within the service. | `default` |

_**Request query parameters**_

None.

_**Request headers**_

| Header           | Optional | Description                                                          | Example            |
| ---------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Content-Type`   |          | MIME type. Required to be `application/json`.                        | `application/json` |
| `Fiware-Service` |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |

_**Request payload**_

Allowed body fields: `type`, `config`.

When present, the resulting datasource configuration is validated before the update is stored.

_**Response code**_

-   Successful operation uses `204 No Content`.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses).

_**Response headers**_

None.

_**Response payload**_

None.

_**Example Request:**_

```bash
curl -i -X PUT http://localhost:8080/datasources/default \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -d '{
        "type": "postgres",
        "config": {
            "username": "postgres",
            "password": "postgres",
            "host": "localhost",
            "port": 5432,
            "database": "trantor"
        }
    }'
```

#### Delete Datasource `DELETE /datasources/{datasourceId}`

Deletes one datasource from the provided `Fiware-Service`.

Deletion is rejected with `409 Conflict` while any FDA in that service is still using the datasource. For datasource
`default`, legacy FDAs without an explicit `datasourceId` are also considered users of that datasource.

_**Request path parameters**_

| Parameter      | Optional | Description                               | Example   |
| -------------- | -------- | ----------------------------------------- | --------- |
| `datasourceId` |          | Datasource identifier within the service. | `default` |

_**Request query parameters**_

None.

_**Request headers**_

| Header           | Optional | Description                                                          | Example   |
| ---------------- | -------- | -------------------------------------------------------------------- | --------- |
| `Fiware-Service` |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor` |

_**Request payload**_

None.

_**Response code**_

-   Successful operation uses `204 No Content`.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses).

_**Response headers**_

None.

_**Response payload**_

None.

_**Example Request:**_

```bash
curl -i -X DELETE http://localhost:8080/datasources/default \
    -H "Fiware-Service: trantor"
```

The delete operation does not validate whether existing FDAs reference the datasource. Any dependent FDA operation will
fail later if datasource resolution is required.

### FDA payload datamodel

A FDA is represented by a JSON object with the following fields:

| Parameter                                                | Optional | Type                    | Description                                                                                                                                                                                                                                                                                                                     |
| -------------------------------------------------------- | -------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                                                     |          | string                  | FDA unique identifier                                                                                                                                                                                                                                                                                                           |
| `description`                                            | ✓        | string                  | A free text used by the client to describe the FDA. If omitted, no description is stored.                                                                                                                                                                                                                                       |
| `query`                                                  | ✓        | string, object, or null | Source query definition. For `postgres`, a SQL query string. For `mongodb`, a Mongo query definition detailed below. It is `null` for datasource-less FDAs such as those created from uploaded tabular files.                                                                                                                   |
| [`refreshPolicy`](#refresh-policy-object)                | ✓        | object                  | Optional policy for automatic refresh.                                                                                                                                                                                                                                                                                          |
| [`objStgConf`](#object-storage-configuration-objstgconf) | ✓        | object                  | Various options to configure the FDA uploaded in the object storage app.                                                                                                                                                                                                                                                        |
| `timeColumn`                                             | ✓        | string                  | Required with `refreshPolicy` of type `window` and `partition`. Column in the table indicating when the data was received (date). In `strict` validation mode, this column must be explicitly projected in the SELECT clause. See [Advanced Topics - Time Column](/doc/05_advanced_topics.md#time-column-behavior) for details. |
| `cached`                                                 | ✓        | boolean                 | If `false`, the FDA is created as only-fresh: no parquet snapshot is maintained and every DA query runs against the datasource. A fixed `defaultDataAccess` is always created; PostgreSQL FDAs also accept custom DAs. See [Only-fresh FDAs](#only-fresh-fdas). Default `true`.                                                 |
| `datasourceId`                                           | ✓        | string                  | Datasource id used to resolve DB credentials for this FDA. If omitted, FDA uses `default`.                                                                                                                                                                                                                                      |
| `validationMode`                                         | ✓        | string                  | Controls synchronous validation during creation. Allowed values: `strict` and `unchecked`. Default `strict`.                                                                                                                                                                                                                    |
| `maxDownloads`                                           | ✓        | integer                 | Optional positive safe integer limiting downloads across the FDA. Omit for unlimited downloads.                                                                                                                                                                                                                                 |
| `expirationDate`                                         | ✓        | string                  | Optional future ISO 8601 timestamp with seconds and timezone, e.g. `2027-01-21T12:00:00Z`. Mutually exclusive with `validityPeriod`.                                                                                                                                                                                            |
| `validityPeriod`                                         | ✓        | string                  | Optional positive human-readable duration, e.g. `3 days`, `6 weeks` or `1 month`, measured from the creation request. Units have fixed lengths: months are 30 days and years are 365 days, as in `refreshInterval`, not calendar months/years as in `fetchSize`/`windowSize`. Mutually exclusive with `expirationDate`.         |
| `lazy`                                                   | ✓        | boolean                 | If `true`, the FDA is created `idle`: nothing is fetched and no refresh is scheduled until its first query, which waits for the fetch. Only for cached FDAs. Always `true` with the `onDemand` refresh policy. See [Lazy FDAs](AdvancedTopics/lazy_fdas.md). Default `false`.                                                   |

For MongoDB datasources, `query` is an object with the following keys:

| Field         | Type   | Description                                                                                                                                                             |
| ------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `collection`  | string | MongoDB collection name.                                                                                                                                                |
| `filter`      | object | MongoDB filter document. Mutually exclusive with `aggregation`.                                                                                                         |
| `projection`  | object | MongoDB projection document defining the fields materialized into the FDA (used with `filter`).                                                                         |
| `aggregation` | array  | MongoDB aggregation pipeline. Mutually exclusive with `filter`. Each stage must be a single-key object, and only stages in the read-only allowlist below are permitted. |

In MongoDB, projection can include more complex operators like `$slice` or `$elemMatch`. See the
[MongoDB projection documentation](https://www.mongodb.com/docs/manual/tutorial/project-fields-from-query-results/) for
details. Nested MongoDB fields can be projected using dot notation:

```json
{
    "projection": {
        "device.name": 1,
        "status": 1
    }
}
```

Projected nested fields are materialized as FDA columns preserving their dot notation (`device.name`).

When generating [defaultDataAccess](AdvancedTopics/default_data_access.md) parameters, dots are replaced by underscores.
For example:

-   Column: `device.name`
-   Parameter: `device_name`

Example Mongo aggregation query:

```json
{
    "collection": "sensors",
    "aggregation": [{ "$match": { "site": "lab" } }, { "$group": { "_id": "$category", "n": { "$sum": 1 } } }]
}
```

Datasource-specific constraints:

-   Mongo datasource FDAs support both cached (`cached=true`, the default) and only-fresh (`cached=false`) mode. See
    [`cached`](#fda-payload-datamodel) and [Only-fresh FDAs](#only-fresh-fdas). Only-fresh Mongo FDAs only have the
    fixed `defaultDataAccess`.
-   MongoDB FDAs datasources support `refreshPolicy.type=window`, enabling sliding-window refresh and partitioning. See
    [Sliding windows and partitioning](AdvancedTopics/sliding_windows_and_partitioning.md) for more details.
-   With `refreshPolicy.type=window`, `timeColumn` must be a raw field of the collection, projected with `1` or `true`
    (not an alias such as `"date_to": "$dateObservedTo"`), because the window condition is applied before the
    projection.
-   `filter` and `aggregation` are mutually exclusive. Exactly one of them must be provided.
-   Cached MongoDB FDAs created in `strict` mode must declare their output columns: a `projection` listing the fields to
    include (`filter` queries), or a final `$project`/`$group` stage (`aggregation` queries). MongoDB is schemaless, so
    without a declared column set the columns would have to be taken from a single sampled document, and any field
    missing from that document would be dropped from the materialized data for every document. Use
    `validationMode=unchecked` to fall back to that sampling behaviour.
-   Aggregation pipelines may only use the following read-only stages: `$match`, `$project`, `$addFields`, `$set`,
    `$unset`, `$group`, `$sort`, `$limit`, `$skip`, `$unwind`, `$count`, `$facet`, `$bucket`, `$bucketAuto`, `$sample`,
    `$replaceRoot`, `$replaceWith`, `$sortByCount`, `$geoNear`, `$redact`. Stages nested inside a `$facet` sub-pipeline
    are validated against this same allowlist. Any other stage is rejected — including write stages (`$out`, `$merge`)
    and cross-collection stages (`$lookup`, `$graphLookup`, `$unionWith`, `$documents`). Cross-collection stages are
    unsupported by design: a Mongo datasource/FDA is scoped to a single declared `collection`, and those stages could
    let a pipeline read data outside that scope.
-   For `filter` queries, if `timeColumn` is provided and `query.projection` is present, the projection must include
    `timeColumn`.
-   For `aggregation` queries, if `timeColumn` is provided and the final stage is `$project`, that final projection must
    include `timeColumn`.

#### Refresh Policy object

Defines how and when the FDA should be automatically refreshed.

| Field                              | Optional | Type   | Description                                                         |
| ---------------------------------- | -------- | ------ | ------------------------------------------------------------------- |
| `type`                             |          | string | Refresh strategy. One of: `none`, `interval`, `window`, `onDemand`. |
| [`params`](#refresh-policy-params) | (\*)     | object | Object with the parameters for the refresh policy type.             |

(\*) Not used when `type` is `none`, mandatory otherwise

`onDemand` schedules no refresh: the FDA is fetched on its first query and again on the first query that finds its data
older than `params.maxAge`, and that query waits for the new data. With `objStgConf.partition` (and `timeColumn`) that
refresh is incremental: it only fetches from the start of the partition where the last successful fetch began. See
[Lazy FDAs and the onDemand refresh policy](AdvancedTopics/lazy_fdas.md).

If omitted, the default policy is:

```json
{ "type": "none" }
```

##### Refresh policy params

| Field                        | Optional | Type   | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ---------------------------- | -------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `maxAge`                     |          | string | **Only for type `onDemand`**, mandatory there. Human interval (e.g. `15 minutes`) after which the data is expired. `onDemand` accepts `maxAge` and `windowSize` only.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `refreshInterval`            |          | string | Not for type `onDemand`. It represents a human interval (e.g. `1 hour`) or a cron expression. The frequency for the scheduled refresh and clean jobs. Must be minor or equal to partition size (if existing) (value of the field [`objstgconf.partition`](#object-storage-configuration-objstgconf)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `consistencyRefreshInterval` | ✓        | string | **Only for type `window`**, it represents a human interval or cron expression used to schedule a periodic full rebuild of the FDA through the manual refresh flow. This helps recover delayed historical data while keeping the incremental sliding-window refresh active. It must be greater than `refreshInterval`, otherwise `InvalidParam` error response will be got                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `fetchSize`                  |          | string | **Only for type `window`**, mandatory there. Time range of data fetched in each scheduled refresh (e.g. last hour/month data). It is formed by a number and a unit (`hour`, `day`, `week`, `month` or `year`), e.g. `3 days`, `2 weeks` or `3 months`; a unit without number counts as amount 1 (`month` = `1 month`). If [`objStgConf.partition`](#object-storage-configuration-objstgconf) is set, the unit must be the partition one (e.g. `month` or `3 months` with `month` partitions), so `hour` is only valid without partitioning. With partitions, each refresh fetches from the start of the oldest partition it covers (e.g. `3 months` on November 4th fetches from August 1st), so the partitions it rewrites are complete. If `windowSize` is set, `fetchSize` must not be greater than it (compared with months of 30 days and years of 365 days, e.g. `3 months` fits in `90 days`). |
| `windowSize`                 | ✓        | string | Temporal interval of data we are gonna keep in storage (e.g. only the data of the last month). This value also affects the first fetch of a window FDA and the manual refresh. Possible values are formed using a number and an allowed unit, e.g.: `3 days`, `6 weeks`, `1 month` and `2 years`. Units without number count as amount 1 (`year` = `1 year`). If omitted, then all data is kept forever, no clean partition is done and the first fetch retrieves all the data (i.e. an "infinite" window). With type `onDemand` it requires `objStgConf.partition`: data older than the window is never fetched, and it is cleaned after each refresh.                                                                                                                                                                                                                                               |

##### Object storage configuration (objstgconf)

This object configures certain aspects of the object storage app when uploading an FDA. The possible keys are:

| Parameter     | Optional | Type    | Description                                                                                                                                           |
| ------------- | -------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `partition`   | ✓        | string  | Tells how the FDA data should be partitioned in the object storage app. Possible values: `day`, `week`, `month` and `year`. Default: no partitioning. |
| `compression` | ✓        | boolean | Tells if the FDA parquet file should be compressed (using `ZSTD` compression) or not. Default: `false` (no compression).                              |

#### Operational fields (read-only)

These fields are **provided in responses** but **cannot be included or modified** in POST or PUT requests:

| Parameter            | Optional | Type   | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| -------------------- | -------- | ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `status`             |          | string | Current FDA execution status (`idle`, `pending`, `fetching`, `transforming`, `uploading`, `completed`, `failed`, `deleting`)                                                                                                                                                                                                                                                                                                                                                                                                           |
| `progress`           |          | number | Execution progress percentage (0–100)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `initFetch`          |          | string | Timestamp of the current/last fetch start (ISO date format)                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `lastFetch`          |          | string | Timestamp of the last completed fetch (ISO date format)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `lastFetchStartedAt` | ✓        | string | Start of the last completed fetch (ISO date format). Incremental `onDemand` refreshes fetch from the start of its partition.                                                                                                                                                                                                                                                                                                                                                                                                           |
| `schema`             | ✓        | array  | `[{name, type}]` describing the FDA columns, e.g. `[{"name":"age","type":"INTEGER"}]`. For cached FDAs created in `strict` mode. PostgreSQL FDAs use the actual database types; MongoDB FDAs use `null` as the type until the first fetch, when the schema is derived from the materialized Parquet (please check more details about MongoDB schema [in this specific section in documentation](02_architecture.md#schema-generation-for-schemaless-datasources).) `type` value refers to DuckDB (the underlying DB technology) types. |

> Note: Including operational fields like `progress` or `status` in POST/PUT requests is ignored by the server. Requests
> including these fields are rejected with `400 BadRequest`.

### FDAs operations

#### List FDAs `GET /{visibility}/fdas`

Returns a list of all the FDAs for that `service`, `servicePath` and `visibility`.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Filters results to exact match.      | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 200 OK
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

Successful operations return `Content-Type` header with `application/json` value.

_**Response payload**_

The payload is an array containing one object per FDA. Each FDA follows the JSON FDA representation format (described in
[FDA payload datamodel](#fda-payload-datamodel) section).

Each element includes `id` and excludes context/internal fields (`_id`, `fdaId`, `service`, `visibility`, `servicePath`,
etc.) because those are already provided by request scope.

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/public/fdas \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Response:**_

```json
[
    {
        "id": "fda_alarms",
        "datasourceId": "default",
        "validationMode": "strict",
        "query": "SELECT * FROM public.alarms",
        "das": {},
        "status": "completed",
        "progress": 100,
        "initFetch": "2026-02-19T07:37:52.084Z",
        "lastFetch": "2026-02-19T07:38:21.263Z",
        "refreshPolicy": {
            "type": "interval",
            "params": { "refreshInterval": "1 hour" }
        },
        "description": "FDA for system alarms",
        "schema": [
            { "name": "entityid", "type": "VARCHAR" },
            { "name": "__SEVERITY__", "type": "VARCHAR" },
            { "name": "created_at", "type": "TIMESTAMP" }
        ]
    }
]
```

#### Create FDA `POST /{visibility}/fdas`

Creates a new FDA

##### Public links with download restrictions

Creation accepts optional `maxDownloads` and either `expirationDate` or `validityPeriod`, as described in the
[FDA payload datamodel](#fda-payload-datamodel). The same fields are accepted as multipart fields on upload. Invalid
policies return `400 InvalidDownloadPolicy`; expired or exhausted policies reject new downloads with `410 FDAExpired` or
`410 DownloadLimitReached`. Restrictions apply to the whole FDA, including private FDAs, and do not replace
authorization. See
[Public links with download restrictions](05_advanced_topics.md#public-links-with-download-restrictions) for examples,
quota semantics, metadata and deployment guidance.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |

_**Request query parameters**_

| Parameter           | Optional | Description                                                                                                                                                                                                                      | Example |
| ------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `defaultDataAccess` | ✓        | Overrides the instance default and enables or disables automatic `defaultDataAccess` creation for this FDA. The default value is taken from `FDA_CREATE_DEFAULT_DATA_ACCESS`; if that env var is not set, the default is `true`. | `false` |

When `validationMode` is set to `unchecked` in the request body, synchronous validation is skipped and initial
`defaultDataAccess` generation is skipped even if this query parameter is enabled.

_**Request headers**_

| Header               | Optional | Description                                                          | Example            |
| -------------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Content-Type`       |          | MIME type. Required to be `application/json`.                        | `application/json` |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Stored and exact-matched on access.  | `/servicePath`     |

_**Request payload**_

The payload is a JSON object containing a FDA that follows the JSON FDA representation format (described in
[FDA payload datamodel](#fda-payload-datamodel) section).

`validationMode` set to `unchecked` is useful for heavy queries where synchronous validation could delay creation. In
this mode FDA creation returns normally, `defaultDataAccess` is not created automatically, and DA compatibility
validation is skipped for that FDA.

_**Example Request:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "fda_alarms",
        "datasourceId": "default",
    "query": "SELECT * FROM public.alarms",
    "description": "FDA de alarmas del sistema",
    "refreshPolicy": {
        "type": "interval",
        "params": { "refreshInterval": "1 hour" }
    },
    "cached": true
  }'
```

_**Example Request disabling default DA:**_

```bash
curl -i -X POST "http://localhost:8080/public/fdas?defaultDataAccess=false" \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath" \
    -d '{
        "id": "fda_alarms_no_default",
        "query": "SELECT * FROM public.alarms",
        "description": "FDA without default DA"
    }'
```

_**Example Request for an only-fresh FDA:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath" \
    -d '{
        "id": "fda_live_alarms",
        "query": "SELECT * FROM public.alarms",
        "description": "Only-fresh FDA",
        "cached": false
    }'
```

_**Example Request with unchecked validation mode:**_

```bash
curl -i -X POST "http://localhost:8080/public/fdas?defaultDataAccess=true" \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath" \
    -d '{
        "id": "fda_heavy_query",
        "query": "SELECT * FROM public.very_large_table",
        "description": "Create without synchronous validation",
        "validationMode": "unchecked",
        "cached": true
    }'
```

_**Example Request for a cached Mongo FDA:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath" \
    -d '{
        "id": "fda_mongo_events",
        "datasourceId": "mongo-default",
        "query": {
            "collection": "events",
            "filter": {
            "site": "lab"
            },
            "projection": {
            "device": 1,
            "status": 1,
            "reading": 1
            }
        },
        "description": "Mongo cached FDA",
        "cached": true
    }'
```

_**Example Request for an only-fresh Mongo FDA:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas \
    -H "Content-Type: application/json" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath" \
    -d '{
        "id": "fda_mongo_live_events",
        "datasourceId": "mongo-default",
        "query": {
            "collection": "events",
            "filter": {
            "site": "lab"
            },
            "projection": {
            "device": 1,
            "status": 1,
            "reading": 1
            }
        },
        "description": "Only-fresh Mongo FDA",
        "cached": false
    }'
```

The FDA created above is queried directly against MongoDB through its fixed DA,
`GET /{visibility}/fdas/fda_mongo_live_events/das/defaultDataAccess/data` (see [Only-fresh FDAs](#only-fresh-fdas)), the
same way an only-fresh PostgreSQL FDA is.

_**Response code**_

-   Successful operation uses 202 Accepted (asynchronous processing)
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None

_**Response payload**_

```json
{
    "id": "fda_alarms",
    "status": "pending"
}
```

_**Example Response:**_

```json
HTTP/1.1 202 Accepted
X-Powered-By: Express
Content-Type: application/json; charset=utf-8

{
    "id": "fda_alarms",
    "status": "pending"
}
```

#### Upload FDA `POST /{visibility}/fdas/upload`

Creates a cached FDA from a tabular file (`CSV`, `XLS`, or `XLSX`) using multipart form data.

This endpoint always creates upload-based FDAs with `validationMode: "strict"`.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |

_**Request query parameters**_

None.

_**Request headers**_

| Header               | Optional | Description                                                          | Example            |
| -------------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Stored and exact-matched on access.  | `/servicePath`     |
| `Content-Type`       |          | Must be `multipart/form-data`                                        | multipart boundary |

The `Content-Type` header refers to the HTTP request as a whole. Since this endpoint uses `multipart/form-data`, the
request contains separate form-data parts. The uploaded `file` part has its own MIME type, which can be `text/csv` for
CSV files, `application/vnd.ms-excel` for XLS files, or
`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` for XLSX files.

_**Request payload (multipart form fields)**_

| Field               | Optional | Type           | Description                                                                                                                                                                                                           |
| ------------------- | -------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`                |          | string         | FDA identifier. Validation of allowed characters is performed during processing; the API accepts the value and returns `202 Accepted`. Invalid identifiers will cause the FDA to fail during asynchronous processing. |
| `file`              |          | file           | CSV/XLS/XLSX file content.                                                                                                                                                                                            |
| `description`       | ✓        | string         | Optional FDA description.                                                                                                                                                                                             |
| `timeColumn`        | ✓        | string         | Time column name. Presence and type are validated asynchronously during processing; the API accepts the value on upload.                                                                                              |
| `objStgConf`        | ✓        | JSON string    | Object storage options (`partition`, `compression`).                                                                                                                                                                  |
| `defaultDataAccess` | ✓        | boolean/string | Overrides default DA auto-creation for this upload.                                                                                                                                                                   |
| `maxDownloads`      | ✓        | integer/string | Positive safe integer download limit; omitted or empty means unlimited.                                                                                                                                               |
| `expirationDate`    | ✓        | string         | Future ISO 8601 timestamp with seconds and timezone. Mutually exclusive with `validityPeriod`; empty is ignored.                                                                                                      |
| `validityPeriod`    | ✓        | string         | Positive human-readable duration, e.g. `7 days`, `6 weeks` or `1 month`. Months are fixed 30 days and years fixed 365 days (not calendar). Mutually exclusive with `expirationDate`; empty is ignored.                |

Upload-based FDAs do not use a datasource or query. Their `datasourceId` and `query` metadata fields are stored as
`null`.

_**Response code**_

-   Successful operation uses 202 Accepted (asynchronous processing). See "Synchronous prevalidation" below for
    immediate `400`/`413`/`415` responses.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

Successful operations return `Content-Type` header with `application/json` value.

_**Response payload**_

```json
{
    "id": "upload_weather",
    "status": "pending"
}
```

_**Synchronous prevalidation**_

-   Invalid `objStgConf` JSON/object shape returns `400`.
-   Invalid `objStgConf.partition` returns `400`.
-   Invalid `objStgConf.compression` returns `400`.
-   `refreshPolicy` is not allowed on uploads; omit it or set it to `{ "type": "none" }`.
-   Unsupported file type returns `415`.
-   File size above configured limit returns `413`.

_**Asynchronous validation and processing**_

If prevalidation passes, the API responds with `202 pending` and processing continues asynchronously (parse file,
convert to parquet, create default DA if enabled). If a semantic issue is discovered while processing (for example a
missing `timeColumn` in uploaded headers), the FDA ends in `status: failed` and the error is stored in FDA metadata.

_**Example Request:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas/upload \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -F "id=upload_weather" \
  -F "description=Weather upload" \
  -F "timeColumn=event_date" \
  -F 'objStgConf={"partition":"day"}' \
  -F "defaultDataAccess=true" \
  -F "file=@./weather.csv"
```

_**Success Response (202):**_

```json
{
    "id": "upload_weather",
    "status": "pending"
}
```

_**Example validation error (400):**_

```json
{
    "error": "InvalidParam",
    "description": "Invalid partition type \"invalid\"."
}
```

_**Example unsupported media error (415):**_

```json
{
    "error": "UnsupportedMediaType",
    "description": "Only CSV, XLS, or XLSX files are allowed"
}
```

#### Get FDA `GET /{visibility}/fdas/{fdaId}`

Returns the FDA requested.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 200 OK
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

Successful operations return `Content-Type` header with `application/json` value.

_**Response payload**_

A JSON object containing the FDA data, excluding redundant context/internal fields (`_id`, `fdaId`, `service`,
`visibility`, `servicePath`, etc.).

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/public/fdas/fda_alarms \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Response:**_

```json
{
    "datasourceId": "default",
    "query": "SELECT * FROM public.alarms",
    "das": {},
    "status": "completed",
    "progress": 100,
    "initFetch": "2026-02-19T07:37:52.084Z",
    "lastFetch": "2026-02-19T07:38:21.263Z",
    "refreshPolicy": {
        "type": "interval",
        "params": { "refreshInterval": "1 hour" }
    },
    "description": "FDA for system alarms",
    "validationMode": "strict",
    "schema": [
        { "name": "entityid", "type": "VARCHAR" },
        { "name": "__SEVERITY__", "type": "VARCHAR" },
        { "name": "created_at", "type": "TIMESTAMP" }
    ]
}
```

#### Regenerate FDA `PUT /{visibility}/fdas/{fdaId}`

Regenerate the FDA, fetching again the source table from DB. An optional body updates some FDA properties before
regenerating it (see the request payload below); without a body the FDA is only regenerated.

For PostgreSQL FDAs in `strict` mode, the source query is validated before regenerating. If it is no longer valid (for
example, its `timeColumn` has been removed), the operation returns `400 InvalidParam` and the FDA is left untouched.
Columns added, removed or renamed in the source table are adopted by the refresh itself, like in any other refresh (see
[Source schema changes](AdvancedTopics/sliding_windows_and_partitioning.md#source-schema-changes)).

The refresh fetches the same data as the first fetch: the whole query, or only the last `windowSize` for `window` FDAs
and for `onDemand` FDAs with `windowSize`. In both cases the partitions that fall out of the window are then removed.

On a lazy or `onDemand` FDA that has never been fetched, the operation enqueues its first fetch (and, for a lazy
`interval` FDA, its recurring refresh jobs) without waiting for it and ignoring the on-demand retry backoff.

The operation may return `409 Conflict` in the following cases:

-   If the FDA is currently being processed (`AlreadyFetching` for a lazy or `onDemand` FDA whose fetch is already
    requested).
-   If the FDA is configured as _fresh-only_ (non-cached) and does not support manual regeneration.
-   If the FDA was created from an uploaded file and no body is sent (`FDAUploadNotRegenerable`): it has no source
    query, so it cannot be regenerated.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

The body is optional. Every field is optional and only the fields sent are updated; the rest keep their stored value.
`query`, `datasourceId`, `cached` and `lazy` cannot be updated (any other field returns `400 BadRequest`), so the
existing DAs keep working. On a lazy or `onDemand` FDA that has never been fetched, the new values are stored and its
first fetch is enqueued, as without a body.

| Parameter        | Type              | Description                                                                                                                                                                                                                                                |
| ---------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `description`    | string            | New FDA description.                                                                                                                                                                                                                                       |
| `timeColumn`     | string or `null`  | New time column. In `strict` mode it is validated against the source query. On a partitioned FDA the stored data is rebuilt from scratch.                                                                                                                  |
| `validationMode` | string            | `strict` or `unchecked`.                                                                                                                                                                                                                                   |
| `refreshPolicy`  | object            | Replaces the stored refresh policy, with the same rules as on creation (including `onDemand` and its `maxAge`). The scheduled refresh jobs are recreated. Setting `onDemand` makes the FDA lazy.                                                           |
| `objStgConf`     | object            | Merged into the stored one (sending only `compression` keeps the partition). Only `partition` and `compression` are accepted. Changing `partition` deletes the stored data and rebuilds it, so the FDA cannot be queried until the regeneration completes. |
| `maxDownloads`   | integer or `null` | New download limit. `null` removes it. Downloads already used are kept, so raising the limit re-enables an exhausted FDA.                                                                                                                                  |
| `expirationDate` | string or `null`  | New download expiration. `null` removes it. Mutually exclusive with `validityPeriod`.                                                                                                                                                                      |
| `validityPeriod` | string or `null`  | New download validity, counted from the update. `null` removes the expiration. Mutually exclusive with `expirationDate`.                                                                                                                                   |

The new values are validated together with the stored ones, using the same rules as on creation (for example, a `window`
refresh policy needs a `timeColumn`, and the unit of `fetchSize` must match the partition). Invalid values return
`400 InvalidUpdateBody` and the FDA is left untouched. If the stored source query is no longer valid and the body does
not change `timeColumn` or `validationMode`, the error is `400 InvalidParam`, the same as without a body.

Example:

```json
{
    "refreshPolicy": {
        "type": "interval",
        "params": { "refreshInterval": "1 hour", "fetchSize": "month" }
    },
    "objStgConf": { "partition": "month" },
    "maxDownloads": 10,
    "validityPeriod": "7 days"
}
```

_**Response code**_

-   Successful operation uses 202 Accepted (asynchronous regeneration)
-   For FDAs created from an uploaded file, a body is only stored (there is no source to refetch from) and the operation
    returns 200 OK with `{ "id": "...", "status": "<current status>" }`. These FDAs cannot change `objStgConf`, and
    their `refreshPolicy` must stay `none`. As they cannot be regenerated, a request without a body returns
    `409 FDAUploadNotRegenerable`.
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None

_**Response payload**_

```json
{
    "id": "fda_alarms",
    "status": "pending"
}
```

#### Delete FDA `DELETE /{visibility}/fdas/{fdaId}`

Delete FDA. Note that deleting a FDA deletes in cascade all the DAs belonging to it.

Deletion is rejected with `409 Conflict` (`FDAProcessing`) while the FDA is being fetched, i.e. while its status is not
`completed`, `failed` or `idle`. This includes the initial fetch right after creation. Retry once the fetch has
finished.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 204 No Content
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None

_**Response payload**_

None

### DA payload datamodel

A DA is represented by a JSON object with the following fields:

| Parameter     | Optional | Type   | Description                                                                                                                              |
| ------------- | -------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `id`          | (\*)     | string | DA identifier, unique within the associated FDA.                                                                                         |
| `description` | ✓        | string | A free text used by the client to describe the DA. If omitted, no description is stored.                                                 |
| `query`       |          | string | Query string, without **FROM**, clause to run over the FDA when invoking the DA                                                          |
| `params`      | ✓        | array  | Array of [param objects](#da-params) to control param values. If omitted, the DA has no query parameters.                                |
| `timeRange`   | ✓        | object | [Time range object](#time-range) naming the params that bound the FDA `timeColumn`. If omitted, queries read every partition of the FDA. |

(\*) The `id` field is mandatory when creating a DA (`POST`) and must not be included when updating a DA (`PUT`).

> Note: `query` is plain SQL, so it can use any SQL clause supported by the underlying engine (DuckDB for cached FDAs,
> PostgreSQL for [only-fresh FDAs](#only-fresh-fdas)), including `LIKE` with wildcards. This is standard SQL, not a
> built-in FDA capability — see
> [SQL Pattern Matching in DA Queries](/doc/05_advanced_topics.md#sql-pattern-matching-in-da-queries) for details.

#### DA Params

Each object in the array `params` can have the following keys:

| Parameter  | Optional | Type    | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------- | -------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`     |          | string  | Name of the param to control.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `type`     |          | string  | Type of the param to enforce. Possible values: _Number_, _Boolean_, _Text_ and _DateTime_.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `required` | ✓        | boolean | Tell if the param must be provided by the user. Default value _false_. If `true` and the value is missing, request fails even when `default` is defined.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `default`  | ✓        | string  | Provide a default value for the param in case it isn't provided. It is applied only when the value is missing and `required` is `false`. If omitted, no default is applied. It can be set to `null` for any `type`, in which case the value passed to the query when the param is missing is `NULL`, useful for optional filters such as `WHERE ($param IS NULL OR field = $param)`.                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `range`    | ✓        | array   | Array with the minimum and maximum value a param can take, bounds included. For `Number` params, numbers. For `DateTime` params, ISO 8601 strings (e.g. `["2024-01-01T00:00:00Z", "2024-12-31T23:59:59Z"]`, compared as instants), `now` or `<amount> <unit> ago` with units `hour`, `day`, `week`, `month` or `year` (e.g. `["1 year ago", "now"]`), which can be mixed. Relative bounds are resolved on each request, with calendar arithmetic in UTC (`1 month ago` on March 31st is February 28th or 29th), so a `default` is only checked against them on each request. It is not allowed for `Boolean` or `Text` params. The array should be consistent (only two elements and, when both bounds are fixed, the first one not greater than the second), otherwise an error will be responsed. If omitted, no range validation is applied. |
| `enum`     | ✓        | array   | Array with all the possible values (`Number` or `Text`) a param can take. If omitted, no enum validation is applied.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |

**Empty string values (`?param=`):** when a query parameter is present but empty, its handling depends on `type`:

-   `Text`: the empty string `""` is a valid value and is used as-is.
-   `Number`, `Boolean`, `DateTime`: the empty string is **not** a valid value for these types and the request fails
    with `400 InvalidQueryParam`, the same as sending any other unparsable value (e.g. `?activity=notanumber`).

This is distinct from omitting the parameter entirely, which is governed by the `required` and `default` keys above.

**Large integers and decimals with `Number`:** an integer value beyond ±9007199254740991 (`Number.MAX_SAFE_INTEGER`),
such as `?big_value=9007199254740993`, is bound to the query as an exact integer, so it can be compared against a
`BIGINT` column without losing precision. Any other value (`1.5`, `1e20`, ...) is bound as a double precision number. If
you need exact decimal comparisons, declare the param as `Text` and cast it in the query, e.g.
`WHERE ($amount IS NULL OR amount = CAST($amount AS DECIMAL(10, 2)))`. See
[Numeric Precision](/doc/05_advanced_topics.md#numeric-precision) for how numeric values are returned in responses.

Example array:

```
[
    {
        "name": "timeinstant",
        "type": "DateTime",
        "default": "2020-08-17T18:25:28.332+01:00",
        "range": ["2020-01-01T00:00:00Z", "2020-12-31T23:59:59Z"]
    },
    {
        "name": "animalname",
        "type": "Text",
        "enum": ["TUNA", "Bandolera"]
    },
    {
        "name": "counted",
        "type": "Boolean",
        "default": true
    },
    {
        "name": "activity",
        "type": "Number",
        "required": true,
        "range": [10, 14]
    }
]
```

#### Time range

The optional `timeRange` object tells which params of the DA hold the bounds of the FDA `timeColumn` in the query:

| Parameter | Optional | Type   | Description                                                                                     |
| --------- | -------- | ------ | ----------------------------------------------------------------------------------------------- |
| `start`   | ✓        | string | Name of the param with the lower bound of the time range.                                       |
| `finish`  | ✓        | string | Name of the param with the upper bound of the time range.                                       |
| `maxSpan` | ✓        | string | Maximum width between the `start` and `finish` values of a request, e.g. `3 months`. See below. |

At least one of `start` and `finish` is required, and each one must be the name of a param declared in `params`;
otherwise the request fails with `400 InvalidParam`.

When the FDA is partitioned, the values received in these params are used to read only the partitions that overlap the
requested range, instead of every partition of the FDA. `timeRange` does not filter rows by itself: the `query` must
still compare `timeColumn` with those params. Pruning has no effect in non-partitioned FDAs. See
[Partition pruning](/doc/AdvancedTopics/sliding_windows_and_partitioning.md#partition-pruning) for details.

`maxSpan` limits how wide the window requested by clients can be, no matter when it starts or ends. It is an amount and
a unit (`hour`, `day`, `week`, `month` or `year`, e.g. `3 months`), and it requires both `start` and `finish`, declared
as `DateTime` params. On each request, `finish` must not be before `start` nor later than `start` plus `maxSpan`, with
calendar arithmetic in UTC (from January 31st, `1 month` reaches February 28th or 29th). If `finish` is not sent, the
current time is used for the check (the query still gets the value or `default` of the param). If `start` is not sent,
or the window is not valid, the request fails with `400 InvalidQueryParam`. Unlike partition pruning, `maxSpan` is
checked in every FDA, partitioned or not, cached or fresh.

To limit when the window can be, declare the params with a [`range`](#da-params), with fixed or relative bounds. Both
can be combined: in the example below, clients can request any window of up to 3 months within the last year.

On update (`PUT`), `timeRange` must be sent again if it is still wanted: a `PUT` without it removes the stored one.
Since `query` is always replaced on update, keeping a previous `timeRange` could leave it pointing to params that the
new query no longer uses as bounds of `timeColumn`, and the DA would silently return fewer rows.

Example:

```json
{
    "id": "da_alarms_by_date",
    "query": "SELECT * WHERE ($from IS NULL OR timeinstant >= CAST($from AS TIMESTAMP)) AND ($to IS NULL OR timeinstant < CAST($to AS TIMESTAMP))",
    "params": [
        { "name": "from", "default": null },
        { "name": "to", "default": null }
    ],
    "timeRange": { "start": "from", "finish": "to" }
}
```

Example with `maxSpan` and relative ranges:

```json
{
    "id": "da_alarms_last_year",
    "query": "SELECT * WHERE timeinstant >= $from AND ($to IS NULL OR timeinstant < $to)",
    "params": [
        { "name": "from", "type": "DateTime", "required": true, "range": ["1 year ago", "now"] },
        { "name": "to", "type": "DateTime", "default": null, "range": ["1 year ago", "now"] }
    ],
    "timeRange": { "start": "from", "finish": "to", "maxSpan": "3 months" }
}
```

### DAs operations

#### List DAs `GET /{visibility}/fdas/{fdaId}/das`

Returns a list of all the DAs associated to a given FDA.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 200 OK
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

Successful operations return `Content-Type` header with `application/json` value.

_**Response payload**_

The payload is an array containing one object per DA. Each DA follows the JSON DA representation format (described in
[DA payload datamodel](#da-payload-datamodel) section).

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/public/fdas/fda_alarms/das \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Response:**_

```json
[
    {
        "id": "da_all_alarms",
        "description": "Todas las alarmas",
        "query": "SELECT * LIMIT 10"
    },
    {
        "id": "da_filter_by_name",
        "description": "Filtrar alarmas por nombre",
        "query": "SELECT entityID, __NAME__, __SEVERITY__ WHERE __NAME__ LIKE $pattern ORDER BY entityID"
    }
]
```

#### Create DA `POST /{visibility}/fdas/{fdaId}/das`

Create a new DA on a given FDA. On only-fresh FDAs (`cached=false`) the DA query is written in PostgreSQL dialect and
MongoDB FDAs do not accept custom DAs; see [Only-fresh FDAs](#only-fresh-fdas).

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example            |
| -------------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Content-Type`       |          | MIME type. Required to be `application/json`.                        | `application/json` |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath`     |

_**Request payload**_

The payload is a JSON object containing a DA that follows the JSON DA representation format (described in
[DA payload datamodel](#da-payload-datamodel) section).

_**Example Request:**_

```bash
curl -i -X POST http://localhost:8080/public/fdas/fda_alarms/das \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "id": "da_all_alarms",
    "description": "Todas las alarmas",
    "query": "SELECT * LIMIT 10"
  }'
```

_**Example Response:**_

```
HTTP/1.1 204 No Content
X-Powered-By: Express
```

_**Response code**_

-   Successful operation uses 204 No Content
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None.

_**Response payload**_

None

#### Get DA `GET /{visibility}/fdas/{fdaId}/das/{daId}`

Return the DA requested.

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |
| `daId`       |          | Id of the DA                                               | `da1`    |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 200 OK
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

Successful operations return `Content-Type` header with `application/json` value.

_**Response payload**_

The payload is a JSON object containing a DA that follows the JSON DA representation format (described in
[DA payload datamodel](#da-payload-datamodel) section).

_**Example Request:**_

```bash
curl -i -X GET http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Response:**_

```json
{
    "description": "Todas las alarmas",
    "query": "SELECT * LIMIT 10",
    "id": "da_all_alarms"
}
```

#### Update DA `PUT /{visibility}/fdas/{fdaId}/das/{daId}`

Update an existing DA. The fixed `defaultDataAccess` of an only-fresh FDA cannot be updated (`409 FDAOnlyFresh`).

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |
| `daId`       |          | Id of the DA                                               | `da1`    |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example            |
| -------------------- | -------- | -------------------------------------------------------------------- | ------------------ |
| `Content-Type`       |          | MIME type. Required to be `application/json`.                        | `application/json` |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`          |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath`     |

_**Request payload**_

The payload is a JSON object containing a DA that follows the JSON DA representation format (described in
[DA payload datamodel](#da-payload-datamodel) section). The DA is updated with that content.

_**Example Request:**_

```bash
curl -i -X PUT http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms \
  -H "Content-Type: application/json" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -d '{
    "description": "Todas las alarmas (actualizado)",
    "query": "SELECT * LIMIT 20"
  }'
```

_**Response code**_

-   Successful operation uses 204 No Content
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None

_**Response payload**_

None

#### Delete DA `DELETE /{visibility}/fdas/{fdaId}/das/{daId}`

Delete DA. The fixed `defaultDataAccess` of an only-fresh FDA cannot be deleted (`409 FDAOnlyFresh`).

_**Request path parameters**_

| Parameter    | Optional | Description                                                | Example  |
| ------------ | -------- | ---------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private` | `public` |
| `fdaId`      |          | Id of the FDA                                              | `fda1`   |
| `daId`       |          | Id of the DA                                               | `da1`    |

_**Request query parameters**_

None so far

_**Request headers**_

| Header               | Optional | Description                                                          | Example        |
| -------------------- | -------- | -------------------------------------------------------------------- | -------------- |
| `Fiware-Service`     |          | Tenant or service, using the common mechanism of the FIWARE platform | `trantor`      |
| `Fiware-ServicePath` |          | NGSI hierarchical service path. Must match the FDA's stored path.    | `/servicePath` |

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 204 No Content
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

None

_**Response payload**_

None

### Data operations

> ⚠️ **Performance Note on `outputType=json`**
>
> The `json` output type requires the entire result set to be buffered in memory and serialized as a single JSON array
> before the response is sent. This can lead to:
>
> -   **High latency and potential timeouts** for large datasets
> -   **Blocking of other concurrent requests** while the JSON payload is being generated
>
> For large result sets, **strongly prefer** `ndjson` (streaming JSON lines) or `csv` (streaming CSV), which send data
> incrementally and avoid these issues. The default output type may change in a future release; explicitly specifying
> the desired format is recommended.
>
> Moreover, `outputType=json` could be discontinued in the future, so you can have backward compatibility issues is you
> still use it.

#### Data Access query `GET /{visibility}/fdas/{fdaId}/das/{daId}/data`

Runs a stored parameterized query for the selected DA. The request path declares the access visibility and the query
string carries DA parameters.

_**Request path parameters**_

| Parameter    | Optional | Description                                                          | Example  |
| ------------ | -------- | -------------------------------------------------------------------- | -------- |
| `visibility` |          | FDA access visibility. Allowed values: `public`, `private`           | `public` |
| `fdaId`      |          | Id of the `fda`. Must be unique in combination with `Fiware-Service` | `fda1`   |
| `daId`       |          | Id of the `da`. Must be unique inside each `fda`                     | `da1`    |

_**Request query parameters**_

The endpoint supports two request styles:

| Parameter     | Optional | Description                                                                                                             | Example                  |
| ------------- | -------- | ----------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| `service`     | ✓        | Tenant or service. Required when using query-style context (instead of FIWARE headers).                                 | `trantor`                |
| `servicePath` | ✓        | NGSI hierarchical service path. Required when using query-style context (instead of FIWARE headers).                    | `/servicePath`           |
| `outputType`  | ✓        | Output format for query-style context. Allowed values: `json`, `ndjson`, `csv`, `xls`, `cda`, `sql`. Default: `ndjson`. | `csv`                    |
| SQL params    | ✓        | Only with SQL output: `sqlTable`, `sqlSchema`, `sqlHypertable` and `sqlFormat`. See [SQL output](#sql-output).          | `sqlFormat=copy`         |
| DA params     | ✓        | DA-specific parameters declared in `params`.                                                                            | `pattern=%25nosignal%25` |

_**Request headers**_

| Header               | Optional | Description                                                                                                                                                                                                                                                                                                                    | Example            |
| -------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------ |
| `Fiware-Service`     | ✓        | Tenant or service for header-style context.                                                                                                                                                                                                                                                                                    | `trantor`          |
| `Fiware-ServicePath` | ✓        | NGSI hierarchical service path for header-style context.                                                                                                                                                                                                                                                                       | `/servicePath`     |
| `Accept`             | ✓        | Response format for header-style context, negotiated via standard HTTP content negotiation. Allowed values: `application/json`, `application/x-ndjson`, `text/csv`, `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` (or `application/vnd.ms-excel`), `application/vnd.fiware.cda+json`, `application/sql`. | `application/json` |

See "Content negotiation and serialization notes" below for the request-style mixing and precedence rules.

_**Request payload**_

None

_**Response code**_

-   Successful operation uses 200 OK
-   If the FDA has not completed its first fetch yet, operation uses 409 Conflict with `FDAUnavailable`
-   For a lazy or `onDemand` FDA without data, or an `onDemand` FDA whose data is older than `maxAge`, the operation
    triggers the fetch and waits for it. It uses 409 Conflict with `FDAUnavailable` if the fetch does not finish within
    `FDA_ON_DEMAND_WAIT_TIMEOUT_MS`, and 503 Service Unavailable with `FDAMaterializationFailed` if it fails
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Behavior note**_

-   DA creation is allowed while an FDA is still processing the first fetch, using an internal one-row synchronous
    parquet snapshot to validate DA query compatibility.
-   Query execution is blocked until the first successful fetch is completed (`lastFetch` available).
-   After that first completion, query execution is allowed even if a later regeneration is in progress, returning the
    last available parquet snapshot.
-   For only-fresh FDAs (`cached=false`) none of the above applies: the query always runs against the datasource. See
    [Only-fresh FDAs](#only-fresh-fdas).

##### Only-fresh FDAs

This endpoint is the only way to read data from any FDA, cached or not. For an FDA created with `cached=false`:

-   The fixed `defaultDataAccess` runs the FDA query as is against its datasource (PostgreSQL or MongoDB), with no
    params. It is created with the FDA whatever `defaultDataAccess`/`FDA_CREATE_DEFAULT_DATA_ACCESS` say, and it cannot
    be created again, updated or deleted (`409 FDAOnlyFresh`).
-   On PostgreSQL FDAs, custom DAs can also be created. Their query is written in **PostgreSQL** dialect and must be a
    `SELECT` without `FROM`: it is run as `SELECT <projection> FROM (<FDA query>) AS fda_source <rest of the DA query>`.
    It is checked when the DA is created (`400 InvalidDAQuery`), but not run against the database, so SQL errors show up
    on the first query. PostgreSQL must be able to infer each param type from its use: a param only compared with
    `IS NULL` needs a cast (`$name::text IS NULL`).
-   On MongoDB FDAs, custom DAs are rejected with `409 FDAOnlyFresh`.
-   Queries require `FDA_ROLE_SYNCQUERIES=true` in the API instance (`503 SyncQueriesDisabled` otherwise) and are
    limited by `FDA_MAX_CONCURRENT_FRESH_QUERIES` (`429 TooManyFreshQueries`).
-   With `Accept: application/x-ndjson` and `Accept: text/csv`, results are streamed from the datasource using a cursor
    (PostgreSQL) or a chunked collection cursor (MongoDB).
-   On PostgreSQL FDAs, results can also be downloaded as a restorable SQL script. See [SQL output](#sql-output).

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_live_alarms/das/defaultDataAccess/data" \
    -H "Fiware-Service: trantor" \
    -H "Fiware-ServicePath: /servicePath"
```

##### SQL output

Only-fresh PostgreSQL FDAs can also return the result as a SQL script, similar to `pg_dump` plain output, that recreates
it as a table in PostgreSQL or TimescaleDB: `outputType=sql` (query-style) or `Accept: application/sql` (header-style),
shaped with the `sqlTable`, `sqlSchema`, `sqlHypertable` and `sqlFormat` query parameters. Cached and MongoDB FDAs
reject it with `400 UnsupportedOutputType`.

👉 Full documentation available at: [`SQL output`](/doc/AdvancedTopics/sql_output.md)

_**Response headers**_

| `outputType` (query-style) | `Accept` (header-style)                                                                           | `Content-Type`                                                      | `Content-Disposition`                 |
| -------------------------- | ------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- | ------------------------------------- |
| `json`                     | `application/json`, missing, or `*/*`                                                             | `application/json`                                                  | —                                     |
| `ndjson` (default)         | `application/x-ndjson`                                                                            | `application/x-ndjson`                                              | —                                     |
| `csv`                      | `text/csv`                                                                                        | `text/csv; charset=utf-8`                                           | `attachment; filename="results.csv"`  |
| `xls`                      | `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` or `application/vnd.ms-excel` | `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` | `attachment; filename="results.xlsx"` |
| `cda`                      | `application/vnd.fiware.cda+json`                                                                 | `application/json`                                                  | —                                     |
| `sql`                      | `application/sql`                                                                                 | `application/sql; charset=utf-8`                                    | `attachment; filename="results.sql"`  |

> Note: for `cda`, the response body follows the CDA-compatible JSON structure shown below, but the actual
> `Content-Type` response header is `application/json`, not `application/vnd.fiware.cda+json`.

_**Response payload**_

Depends on the resolved output format:

-   `json` (or default in header-style context): array of JSON objects, each one being a record result of the stored
    parameterized query.
-   `application/x-ndjson`: one JSON object per line (streamed response).
-   `text/csv`: comma-separated values file. The first row contains column names. Values containing commas,
    double-quotes or newlines are quoted.
-   spreadsheet MIME types: Excel workbook (`.xlsx` format, Office Open XML). The first row contains column names.
-   `sql` (`application/sql`): SQL script that recreates the result as a table. See
    [SQL output](/doc/AdvancedTopics/sql_output.md).
-   `cda` (`application/vnd.fiware.cda+json`): CDA-compatible JSON structure:

```json
{
    "metadata": [{ "colIndex": 0, "colName": "column1" }, ...],
    "resultset": [["value1", "value2", ...]],
    "queryInfo": {
        "pageStart": 0,
        "pageSize": 10,
        "totalRows": 120
    }
}
```

_**Content negotiation and serialization notes**_

-   In header-style context, response format is negotiated through the `Accept` header (using the
    [standard HTTP content negotiation mechanism](https://datatracker.ietf.org/doc/html/rfc2616#section-12)).
-   In query-style context, response format is controlled by `outputType` query parameter.
-   `Fiware-Service`/`Fiware-ServicePath` headers cannot be mixed with `service`/`servicePath` query parameters; if both
    are present, the API returns `409 RequestStyleConflict`.
-   Precedence: within query-style context, `outputType` always determines the response format, and an `Accept` header
    sent alongside it is ignored. Header-style context does not accept `outputType` as a query parameter — it is
    rejected with `400 BadRequest` rather than being ignored in favor of `Accept` (see "Unsupported query fields"
    below).
-   The CDA-compatible JSON representation can be requested using `outputType=cda` in query-style context or
    `Accept: application/vnd.fiware.cda+json` in header-style context. It returns a tabular JSON payload (`metadata`,
    `resultset`, `queryInfo`).
-   If `Accept` does not include a supported format in header-style context, the API returns `406 NotAcceptable`.
-   Unsupported query fields are rejected with `400 BadRequest`.
-   `fresh` query field is rejected with `400 BadRequest`.
-   Date values are normalized to strings (ISO 8601) before JSON/NDJSON/CSV serialization.
-   Numeric database values are returned as JSON numbers, including 64-bit and 128-bit integers beyond
    `Number.MAX_SAFE_INTEGER`, which keep all their digits. `DECIMAL` / `NUMERIC` values are returned as strings to
    preserve their exact scale. See [Numeric Precision](/doc/05_advanced_topics.md#numeric-precision).
-   With `Accept: text/csv`, `Accept: application/x-ndjson` and `Accept: application/sql`, responses are streamed.
-   `sqlTable`, `sqlSchema`, `sqlHypertable` and `sqlFormat` are only accepted with SQL output (`400 BadRequest`
    otherwise), and are not passed to the DA as params.

_**Example Request (without DA parameters):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms/data" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Response:**_

```json
[
    {
        "entityid": "alarm_nosignal_001",
        "entitytype": "template",
        "__ALERTDESCRIPTION__": "Regla que evalua si llegan medidas",
        "__NAME__": "nosignal_001",
        "__SEVERITY__": "medium",
        "__TIME_BETWEEN_NOTIF__": "3600000",
        "templateid": "alarm_nosenal_usuario",
        "__ATTR__": null,
        "__OPER__": null,
        "__UMBRAL__": null,
        "created_at": "2026-02-11 10:41:17.960528"
    },
    {
        "entityid": "alarm_threshold_04",
        "entitytype": "template",
        "__ALERTDESCRIPTION__": "Alerta de nivel de llenado por superación de umbral",
        "__NAME__": "threshold_04",
        "__SEVERITY__": "medium",
        "__TIME_BETWEEN_NOTIF__": "1800000",
        "templateid": "comparacion_umbral_usuario",
        "__ATTR__": "fillingLevel",
        "__OPER__": ">=",
        "__UMBRAL__": 0.9,
        "created_at": "2026-02-11 10:41:17.960528"
    }
]
```

_**Example Request (with parameters):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_filter_by_name/data?pattern=%25nosignal%25" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath"
```

_**Example Request (query-style context):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_filter_by_name/data?service=trantor&servicePath=%2FservicePath&pattern=%25nosignal%25"
```

_**Example Request (query-style CDA-compatible JSON):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_filter_by_name/data?service=trantor&servicePath=%2FservicePath&outputType=cda&pattern=%25nosignal%25"
```

_**Example Request (CSV output):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms/data" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
    -H "Accept: text/csv" \
  --output results.csv
```

_**Example Request (Excel output):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms/data" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
    -H "Accept: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" \
  --output results.xlsx
```

_**Example Request (NDJSON streaming):**_

```bash
curl -i -X GET "http://localhost:8080/public/fdas/fda_alarms/das/da_all_alarms/data" \
  -H "Fiware-Service: trantor" \
  -H "Fiware-ServicePath: /servicePath" \
  -H "Accept: application/x-ndjson"
```

#### Query `/plugin/cda/api/doQuery` (Pentaho CDA legacy support)

This endpoint provides backward compatibility with legacy Pentaho CDA clients.

It acts as a wrapper over the internal FDA query execution engine, adapting CDA-style requests into FDA-compatible
executions and transforming the response into CDA-compatible format.

This endpoint does **not** execute queries directly. It delegates execution to the FDA query engine.

Supported methods:

-   `GET /plugin/cda/api/doQuery`
-   `POST /plugin/cda/api/doQuery`

_**Request headers**_

| Header           | Optional | Description                                                              | Example   |
| ---------------- | -------- | ------------------------------------------------------------------------ | --------- |
| `Content-Type`   | ✓        | For `POST`, should be `application/x-www-form-urlencoded`                | —         |
| `Fiware-Service` | ✓        | Tenant/service name. If not present, it is derived from the `path` field | `trantor` |

> NOTE: different from other FDA endpoints used to get data, this legacy endpoint does not use the `Accept` header (it
> is ignored if the client includes it in the request). The response format is always controlled by the `outputType`
> query/body parameter (default: `json`).

---

_**Request payload**_

For `POST`, send as `application/x-www-form-urlencoded` body.

For `GET`, send as query parameters.

| Field          | Optional | Description                                                                                                                                                                                                                             | Example                              |
| -------------- | -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| `path`         |          | Path used to resolve context (`visibility`, `service`, and FDA id). Supported formats include `/public/<service>/...` and `home/<service>/verticals/public/<fda>.cda`. If no explicit FDA id is present, it defaults to `dataAccessId`. | `/public/service/verticals/sql/fda1` |
| `dataAccessId` |          | Identifier of the Data Access (DA) inside the FDA                                                                                                                                                                                       | `da1`                                |
| `outputType`   | ✓        | Format of the returned results. **Default:** `json`. Allowed values: `json`, `ndjson`, `csv`, `xls`. `ndjson` is accepted but behaves the same as `json` on this endpoint (see Response headers below).                                 | `csv`                                |
| `param*`       | ✓        | Query parameters prefixed with `param`. If omitted, no DA query parameters are passed.                                                                                                                                                  | `parammunicipality=NA`               |
| `pageSize`     | ✓        | Pagination size (must be handled explicitly by the DA). If omitted, this field is not passed and DA defaults apply.                                                                                                                     | `10`                                 |
| `pageStart`    | ✓        | Pagination offset (must be handled explicitly by the DA). If omitted, this field is not passed and DA defaults apply.                                                                                                                   | `0`                                  |

---

_**Path-to-scope convention (legacy CDA)**_

In this compatibility endpoint, `visibility` and `servicePath` are resolved from `path` to preserve Pentaho legacy
behavior:

-   `visibility`: extracted from `path` (`public` or `private`)
-   `servicePath`: normalized as `/${visibility}`

This convention is intentional and backward compatible with legacy clients that did not manage `Fiware-ServicePath`.

---

_**Response code**_

-   Successful operation uses 200 OK
-   Errors use a non-2xx and (optionally) an error payload. See subsection on [Error Responses](#error-responses) for
    more details.

_**Response headers**_

| `outputType` value | `Content-Type`                                                      | `Content-Disposition`                 |
| ------------------ | ------------------------------------------------------------------- | ------------------------------------- |
| `json` (default)   | `application/json`                                                  | —                                     |
| `ndjson`           | `application/json`                                                  | —                                     |
| `csv`              | `text/csv`                                                          | `attachment; filename="results.csv"`  |
| `xls`              | `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` | `attachment; filename="results.xlsx"` |

> Note: unlike the `GET /{visibility}/fdas/{fdaId}/das/{daId}/data` endpoint, this legacy endpoint does not stream
> NDJSON. `outputType=ndjson` is accepted for compatibility but returns the exact same response as `json` (the
> CDA-compatible structure below, not line-delimited). See [Limitations](/doc/05_advanced_topics.md#limitations) in
> Advanced Topics.

_**Response payload**_

Depends on `outputType`:

-   `json` and `ndjson` (identical on this endpoint): CDA-compatible structure. Note this is **not** a plain JSON array
    like the `json` output of `GET /{visibility}/fdas/{fdaId}/das/{daId}/data` — this legacy endpoint always wraps
    results in the `{ metadata, resultset, queryInfo }` shape, regardless of `outputType`:

```json
{
    "metadata": [{ "colIndex": 0, "colName": "column1" }, ...],
    "resultset": [["value1", "value2", ...]],
    "queryInfo": {
        "pageStart": 0,
        "pageSize": 10,
        "totalRows": 120
    }
}
```

-   `csv`: comma-separated values file with column names in the first row.
-   `xls`: Excel workbook (`.xlsx` format, Office Open XML) with column names in the first row.

_**Example Request (JSON):**_

```bash
curl -i -X POST "http://localhost:8085/plugin/cda/api/doQuery" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -H "Fiware-Service: trantor" \
  -d "path=/public/trantor/verticals/sql/da1" \
  -d "dataAccessId=da1" \
  -d "pageSize=10"
```

_**Example Request (GET + query params, JSON):**_

```bash
curl -i -X GET "http://localhost:8085/plugin/cda/api/doQuery?path=/public/trantor/verticals/sql/fda1&dataAccessId=da1&paramminAge=25&pageSize=10&pageStart=0"
```

_**Example Request (GET legacy CKAN/Pentaho style + CSV):**_

```bash
curl -i -X GET "http://localhost:8085/plugin/cda/api/doQuery?path=home/trantor/verticals/public/environment.cda&dataAccessId=airqualityobserved&paramstart=2023-01-01%2000%3A00%3A00&paramfinish=2023-03-30%2023%3A59%3A59&_TRUST_USER_=opendata_trantor&outputType=csv" \
    --output results.csv
```

_**Example Response (JSON):**_

```json
{
    "metadata": [{ "colIndex": 0, "colName": "column1" }],
    "resultset": [["value1", "value2"]],
    "queryInfo": {
        "pageStart": 0,
        "pageSize": 10,
        "totalRows": 2
    }
}
```

_**Example Request (CSV output):**_

```bash
curl -i -X POST "http://localhost:8085/plugin/cda/api/doQuery" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -H "Fiware-Service: trantor" \
  -d "path=/public/trantor/verticals/sql/fda1" \
  -d "dataAccessId=da1" \
  -d "outputType=csv" \
  --output results.csv
```

_**Example Request (Excel output):**_

```bash
curl -i -X POST "http://localhost:8085/plugin/cda/api/doQuery" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -H "Fiware-Service: trantor" \
  -d "path=/public/trantor/verticals/sql/fda1" \
  -d "dataAccessId=da1" \
  -d "outputType=xls" \
  --output results.xlsx
```

---

## 🧭 Navigation

-   [⬅️ Previous: Architecture](/doc/02_architecture.md)
-   [🏠 Main index](../README.md#documentation)
-   [➡️ Next: Config And Operational Guide](/doc/04_config_operational_guide.md)
