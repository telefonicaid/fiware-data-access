// Copyright 2025 Telefónica Soluciones de Informática y Comunicaciones de España, S.A.U.
// PROJECT: fiware-data-access
//
// This software and / or computer program has been developed by Telefónica Soluciones
// de Informática y Comunicaciones de España, S.A.U (hereinafter TSOL) and is protected
// as copyright by the applicable legislation on intellectual property.
//
// It belongs to TSOL, and / or its licensors, the exclusive rights of reproduction,
// distribution, public communication and transformation, and any economic right on it,
// all without prejudice of the moral rights of the authors mentioned above. It is expressly
// forbidden to decompile, disassemble, reverse engineer, sublicense or otherwise transmit
// by any means, translate or create derivative works of the software and / or computer
// programs, and perform with respect to all or part of such programs, any type of exploitation.
//
// Any use of all or part of the software and / or computer program will require the
// express written consent of TSOL. In all cases, it will be necessary to make
// an express reference to TSOL ownership in the software and / or computer
// program.
//
// Non-fulfillment of the provisions set forth herein and, in general, any violation of
// the peaceful possession and ownership of these rights will be prosecuted by the means
// provided in both Spanish and international law. TSOL reserves any civil or
// criminal actions it may exercise to protect its rights.

/**
 * @swagger
 * components:
 *   parameters:
 *     VisibilityPath:
 *       name: visibility
 *       in: path
 *       required: true
 *       description: FDA access visibility.
 *       schema:
 *         type: string
 *         enum: [public, private]
 *       example: public
 *     FdaIdPath:
 *       name: fdaId
 *       in: path
 *       required: true
 *       description: Id of the FDA.
 *       schema:
 *         type: string
 *       example: fda_alarms
 *     DaIdPath:
 *       name: daId
 *       in: path
 *       required: true
 *       description: Id of the DA.
 *       schema:
 *         type: string
 *       example: da_all_alarms
 *     DatasourceIdPath:
 *       name: datasourceId
 *       in: path
 *       required: true
 *       description: Datasource identifier within the service.
 *       schema:
 *         type: string
 *       example: default
 *     FiwareServiceHeader:
 *       name: Fiware-Service
 *       in: header
 *       required: true
 *       description: Tenant or service, using the common mechanism of the FIWARE platform.
 *       schema:
 *         type: string
 *       example: trantor
 *     FiwareServicePathHeader:
 *       name: Fiware-ServicePath
 *       in: header
 *       required: true
 *       description: NGSI hierarchical service path. Must be a non-root absolute path (e.g. `/servicePath`).
 *       schema:
 *         type: string
 *       example: /servicePath
 *     FiwareServiceHeaderOptional:
 *       name: Fiware-Service
 *       in: header
 *       required: false
 *       description: >
 *         Tenant/service for **header-style** context. Required unless the equivalent `service` query parameter
 *         is used instead; mixing both styles returns `409 RequestStyleConflict`.
 *       schema:
 *         type: string
 *       example: trantor
 *     FiwareServicePathHeaderOptional:
 *       name: Fiware-ServicePath
 *       in: header
 *       required: false
 *       description: >
 *         Service path for **header-style** context. Required unless the equivalent `servicePath` query parameter
 *         is used instead; mixing both styles returns `409 RequestStyleConflict`.
 *       schema:
 *         type: string
 *       example: /servicePath
 *     ServiceQueryOptional:
 *       name: service
 *       in: query
 *       required: false
 *       description: >
 *         Tenant/service for **query-style** context. Required (together with `servicePath`) when not using the
 *         `Fiware-Service`/`Fiware-ServicePath` headers instead.
 *       schema:
 *         type: string
 *       example: trantor
 *     ServicePathQueryOptional:
 *       name: servicePath
 *       in: query
 *       required: false
 *       description: Service path for **query-style** context. Required together with `service`.
 *       schema:
 *         type: string
 *       example: /servicePath
 *     OutputTypeQueryOptional:
 *       name: outputType
 *       in: query
 *       required: false
 *       description: Output format used in **query-style** context. Ignored (and rejected) in header-style context.
 *       schema:
 *         type: string
 *         enum: [json, ndjson, csv, xls, cda, sql]
 *         default: ndjson
 *       example: csv
 *     SqlTableQuery:
 *       name: sqlTable
 *       in: query
 *       required: false
 *       description: >
 *         Only with SQL output (`outputType=sql` or `Accept: application/sql`). Name of the table created by the
 *         dump. Default: `<fdaId>_<daId>`, or `<fdaId>` for `defaultDataAccess`.
 *       schema:
 *         type: string
 *         pattern: '^[A-Za-z0-9_-]{1,63}$'
 *       example: measures_backup
 *     SqlSchemaQuery:
 *       name: sqlSchema
 *       in: query
 *       required: false
 *       description: >
 *         Only with SQL output. Schema of the table, created by the dump if it does not exist. Without it the table
 *         is created in the restore session `search_path`.
 *       schema:
 *         type: string
 *         pattern: '^[A-Za-z0-9_-]{1,63}$'
 *       example: backups
 *     SqlHypertableQuery:
 *       name: sqlHypertable
 *       in: query
 *       required: false
 *       description: >
 *         Only with SQL output. Column returned by the query used as time dimension of a TimescaleDB hypertable
 *         (`create_hypertable` with `by_range`, TimescaleDB 2.13 or later). Without it no hypertable is created.
 *       schema:
 *         type: string
 *       example: timeinstant
 *     SqlFormatQuery:
 *       name: sqlFormat
 *       in: query
 *       required: false
 *       description: >
 *         Only with SQL output. `insert` writes multi-row `INSERT` statements that any client can run; `copy`
 *         writes a `COPY ... FROM stdin` block, smaller and faster to load, that only `psql` can run.
 *       schema:
 *         type: string
 *         enum: [insert, copy]
 *         default: insert
 *       example: copy
 *     AcceptDataHeader:
 *       name: Accept
 *       in: header
 *       required: false
 *       description: >
 *         Response format for **header-style** context, negotiated via standard HTTP content negotiation.
 *         Missing or a wildcard value resolves to `application/json`.
 *       schema:
 *         type: string
 *         enum:
 *           - application/json
 *           - application/x-ndjson
 *           - text/csv
 *           - application/vnd.openxmlformats-officedocument.spreadsheetml.sheet
 *           - application/vnd.ms-excel
 *           - application/vnd.fiware.cda+json
 *           - application/sql
 *       example: application/json
 *     CdaPathQuery:
 *       name: path
 *       in: query
 *       required: true
 *       description: >
 *         Path used to resolve context (`visibility`, `service`, and FDA id). Supported formats include
 *         `/public/<service>/...` and `home/<service>/verticals/public/<fda>.cda`. If no explicit FDA id is
 *         present, it defaults to `dataAccessId`.
 *       schema:
 *         type: string
 *       example: /public/trantor/verticals/sql/fda1
 *     CdaDataAccessIdQuery:
 *       name: dataAccessId
 *       in: query
 *       required: true
 *       description: Identifier of the Data Access (DA) inside the FDA.
 *       schema:
 *         type: string
 *       example: da1
 *     CdaOutputTypeQuery:
 *       name: outputType
 *       in: query
 *       required: false
 *       description: >
 *         Format of the returned results. `ndjson` is accepted but behaves the same as `json` on this endpoint
 *         (both return the CDA-compatible structure, not line-delimited output).
 *       schema:
 *         type: string
 *         enum: [json, ndjson, csv, xls]
 *         default: json
 *       example: json
 *     CdaPageSizeQuery:
 *       name: pageSize
 *       in: query
 *       required: false
 *       description: Pagination size. Must be handled explicitly by the DA query; if omitted, DA defaults apply.
 *       schema:
 *         type: integer
 *       example: 10
 *     CdaPageStartQuery:
 *       name: pageStart
 *       in: query
 *       required: false
 *       description: Pagination offset. Must be handled explicitly by the DA query; if omitted, DA defaults apply.
 *       schema:
 *         type: integer
 *       example: 0
 *
 *   responses:
 *     BadRequest:
 *       description: >
 *         `BadRequest`: missing/invalid values in body, headers or query parameters (`Fiware-Service`,
 *         `Fiware-ServicePath` and `visibility` are required for all tenant-scoped operations).
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/Error'
 *     NotAcceptable:
 *       description: '`NotAcceptable`: the `Accept` header does not allow any supported response format.'
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/Error'
 *     DataQueryResult:
 *       description: >
 *         Query results. In header-style context the format is chosen via content negotiation (`Accept`); in
 *         query-style context it is chosen via `outputType` (default `ndjson`). `ndjson`, `csv` and `sql` responses
 *         are streamed incrementally. Values are serialized the same way in every format and for both cached and fresh
 *         queries: dates as ISO 8601 strings, numbers as JSON numbers (64/128-bit integers keep all their digits,
 *         also beyond 2^53 − 1), and `DECIMAL`/`NUMERIC` values as strings to keep their exact scale. In `.xlsx`
 *         output, integers beyond 2^53 − 1 are written as text.
 *       content:
 *         application/json:
 *           schema:
 *             type: array
 *             items:
 *               type: object
 *             description: One JSON object per result record.
 *         application/x-ndjson:
 *           schema:
 *             type: string
 *             description: One JSON object per line (streamed).
 *         text/csv:
 *           schema:
 *             type: string
 *             description: Comma-separated values, quoted where needed. First row contains column names.
 *         application/vnd.openxmlformats-officedocument.spreadsheetml.sheet:
 *           schema:
 *             type: string
 *             format: binary
 *             description: Excel workbook (.xlsx, Office Open XML). First row contains column names.
 *         application/vnd.fiware.cda+json:
 *           schema:
 *             allOf:
 *               - $ref: '#/components/schemas/CdaResult'
 *             description: >
 *               CDA-compatible JSON structure. Note the actual `Content-Type` response header is `application/json`,
 *               not `application/vnd.fiware.cda+json`.
 *         application/sql:
 *           schema:
 *             type: string
 *             description: >
 *               Only-fresh PostgreSQL FDAs only. SQL script, similar to `pg_dump` plain output, that recreates the
 *               result as a table in one transaction: `CREATE TABLE` with the source column types, an optional
 *               `create_hypertable`, and the rows as `INSERT` statements or a `COPY ... FROM stdin` block.
 *     CdaQueryResult:
 *       description: Query results in the format selected by `outputType`.
 *       content:
 *         application/json:
 *           schema:
 *             allOf:
 *               - $ref: '#/components/schemas/CdaResult'
 *             description: >
 *               Used for both `outputType=json` and `outputType=ndjson` (identical on this legacy endpoint; always
 *               the CDA-compatible `{ metadata, resultset, queryInfo }` structure, never a plain array).
 *         text/csv:
 *           schema:
 *             type: string
 *             description: Comma-separated values with column names in the first row.
 *         application/vnd.openxmlformats-officedocument.spreadsheetml.sheet:
 *           schema:
 *             type: string
 *             format: binary
 *             description: Excel workbook (.xlsx) with column names in the first row.
 *
 *   schemas:
 *     Error:
 *       type: object
 *       required: [error]
 *       properties:
 *         error:
 *           type: string
 *           description: Machine-readable error code.
 *           example: BadRequest
 *         description:
 *           type: string
 *           description: >
 *             Additional human-readable information. Exact wording may vary between FDA versions; do not rely on
 *             it for programmatic logic.
 *           example: Missing params in the request
 *
 *     PendingStatus:
 *       type: object
 *       properties:
 *         id:
 *           type: string
 *           example: fda_alarms
 *         status:
 *           type: string
 *           enum: [pending, idle]
 *           description: '`idle` when the FDA is lazy and will be fetched on its first query.'
 *           example: pending
 *
 *     RefreshPolicyParams:
 *       type: object
 *       description: Parameters for the refresh policy. Not used when `type` is `none`, mandatory otherwise.
 *       properties:
 *         maxAge:
 *           type: string
 *           description: >
 *             Only for type `onDemand`, and mandatory there. Human interval (e.g. "15 minutes") after which the
 *             data is considered expired. An expired FDA is fetched again only when a query arrives, and that
 *             query waits for the new data. With `objStgConf.partition`, that refresh only fetches the data from
 *             the start of the partition of the last successful fetch.
 *           example: 15 minutes
 *         refreshInterval:
 *           type: string
 *           description: >
 *             Human interval (e.g. "1 hour") or cron expression. Frequency for the scheduled refresh/clean jobs.
 *             Must be less than or equal to the partition size, if configured.
 *           example: 1 hour
 *         consistencyRefreshInterval:
 *           type: string
 *           description: >
 *             Only for type `window`. Human interval or cron expression used to schedule a periodic full rebuild
 *             of the FDA, to recover delayed historical data while keeping incremental refresh active. Must be
 *             greater than `refreshInterval`.
 *           example: 1 day
 *         fetchSize:
 *           type: string
 *           description: >
 *             Only for type `window`. Time range fetched on each scheduled run, as a number and a unit (`hour`,
 *             `day`, `week`, `month` or `year`), e.g. "3 days" or "3 months"; a unit without a number counts as
 *             amount 1. When `objStgConf.partition` is set, the unit must be the partition one and each run fetches
 *             from the start of the oldest partition it covers; `hour` is only valid without partitioning.
 *             It must not be greater than `windowSize` (months count as 30 days and years as 365 days).
 *           example: 3 months
 *         windowSize:
 *           type: string
 *           description: >
 *             Temporal interval of data kept in storage (e.g. "3 days", "6 weeks", "1 month", "2 years"; a unit
 *             without a number counts as amount 1). Also affects the first fetch and manual regeneration. If
 *             omitted, all data is kept forever (no clean partition is done).
 *             With type `onDemand` it requires `objStgConf.partition`; data older than the window is never fetched
 *             and is cleaned after each refresh.
 *           example: 1 month
 *       example:
 *         refreshInterval: 1 hour
 *
 *     RefreshPolicy:
 *       type: object
 *       description: 'Policy for automatic FDA refresh. Defaults to `{ "type": "none" }` when omitted.'
 *       required: [type]
 *       properties:
 *         type:
 *           type: string
 *           enum: [none, interval, window, onDemand]
 *           description: >
 *             `onDemand` never refreshes on a schedule: the FDA is fetched on its first query and again on the
 *             first query after `params.maxAge`. It is always `lazy`.
 *         params:
 *           $ref: '#/components/schemas/RefreshPolicyParams'
 *
 *     ObjStgConf:
 *       type: object
 *       description: Options to configure the FDA uploaded to the object storage system.
 *       properties:
 *         partition:
 *           type: string
 *           enum: [day, week, month, year]
 *           description: How FDA data is partitioned in object storage. Default is no partitioning.
 *         compression:
 *           type: boolean
 *           default: false
 *           description: Whether the FDA Parquet file is compressed using ZSTD compression.
 *
 *     Param:
 *       type: object
 *       description: Controls a single query parameter accepted by a DA.
 *       required: [name, type]
 *       properties:
 *         name:
 *           type: string
 *           description: Name of the param to control.
 *         type:
 *           type: string
 *           enum: [Number, Boolean, Text, DateTime]
 *           description: >
 *             Type the value is coerced to. For `Number`, an integer beyond 2^53 − 1 is bound to the query as an
 *             exact integer, so it can be compared with `BIGINT` columns; any other value is bound as a double.
 *         required:
 *           type: boolean
 *           default: false
 *           description: >
 *             Whether the param must be provided by the client. If `true` and the value is missing, the request
 *             fails even when `default` is defined.
 *         default:
 *           description: >
 *             Default value applied only when the value is missing and `required` is `false`. Can be `null` for
 *             any `type`, in which case `NULL` is bound to the query, useful for optional filters such as
 *             `WHERE ($param IS NULL OR field = $param)`.
 *         range:
 *           type: array
 *           description: >
 *             `[min, max]` the value must fall within, bounds included: numbers for `Number` params, and for
 *             `DateTime` params ISO 8601 strings (compared as instants), `now` or `<amount> <unit> ago` (units
 *             `hour`, `day`, `week`, `month` and `year`, e.g. `["1 year ago", "now"]`). Relative bounds are resolved
 *             on each request, with calendar arithmetic in UTC. Not allowed for `Boolean` or `Text` params. When
 *             both bounds are fixed, the first value must not be greater than the second.
 *           items:
 *             oneOf:
 *               - type: number
 *               - type: string
 *           minItems: 2
 *           maxItems: 2
 *         enum:
 *           type: array
 *           description: All possible values (`Number` or `Text`) the param can take.
 *           items: {}
 *       example:
 *         name: activity
 *         type: Number
 *         required: true
 *         range: [10, 14]
 *
 *     MongoQuery:
 *       type: object
 *       description: >
 *         Mongo query definition used when the FDA's datasource type is `mongodb`. `filter` and `aggregation` are
 *         mutually exclusive; exactly one must be provided. Aggregation pipelines may only use a fixed allowlist
 *         of read-only stages: `$match`, `$project`, `$addFields`, `$set`, `$unset`, `$group`, `$sort`, `$limit`,
 *         `$skip`, `$unwind`, `$count`, `$facet`, `$bucket`, `$bucketAuto`, `$sample`, `$replaceRoot`,
 *         `$replaceWith`, `$sortByCount`, `$geoNear`, `$redact` (stages nested inside a `$facet` sub-pipeline are
 *         validated against the same allowlist). Any other stage is rejected, including write stages (`$out`,
 *         `$merge`), cross-collection stages (`$lookup`, `$graphLookup`, `$unionWith`, `$documents` - a Mongo FDA
 *         is scoped to a single declared `collection`), and administrative/introspection stages.
 *       required: [collection]
 *       properties:
 *         collection:
 *           type: string
 *           description: MongoDB collection name.
 *         filter:
 *           type: object
 *           description: MongoDB filter document. Mutually exclusive with `aggregation`.
 *         projection:
 *           type: object
 *           description: >
 *             MongoDB projection document defining the fields materialized into the FDA (used with `filter`).
 *             Required for cached FDAs in `strict` mode. Aggregation queries must declare their output columns
 *             with a final `$project` or `$group` stage.
 *             Nested fields can be projected using dot notation (e.g. `device.name`) and are materialized
 *             preserving that dot notation; in generated `defaultDataAccess` parameters, dots are replaced by
 *             underscores (e.g. `device_name`).
 *         aggregation:
 *           type: array
 *           description: >
 *             MongoDB aggregation pipeline. Mutually exclusive with `filter`. Each stage is a single-key object;
 *             only stages in the read-only allowlist are permitted (see the `MongoQuery` description).
 *           items:
 *             type: object
 *       example:
 *         collection: sensors
 *         aggregation:
 *           - $match: { site: lab }
 *           - $group: { _id: $category, n: { $sum: 1 } }
 *
 *     FdaCreateRequest:
 *       type: object
 *       description: >
 *         FDA payload accepted by `POST /{visibility}/fdas`. Read-only/operational fields (`status`, `progress`,
 *         `initFetch`, `lastFetch`) must not be included and are rejected with `400 BadRequest`.
 *       additionalProperties: false
 *       required: [id, query]
 *       properties:
 *         maxDownloads:
 *           type: integer
 *           minimum: 1
 *           maximum: 9007199254740991
 *           description: Optional lifetime quota shared by all data endpoints, DAs and formats. Admitted requests consume quota even if interrupted or execution fails.
 *           example: 5
 *         expirationDate:
 *           type: string
 *           format: date-time
 *           description: Future ISO 8601 timestamp with timezone. Mutually exclusive with validityPeriod.
 *         validityPeriod:
 *           type: string
 *           pattern: '^(?:(\d+)\s+)?(second|minute|hour|day|week|month|year)s?$'
 *           description: Positive duration in seconds, minutes, hours, days, weeks, 30-day months or 365-day years (fixed lengths as in refreshInterval, not calendar months/years as in fetchSize/windowSize), starting at creation. Mutually exclusive with expirationDate.
 *           example: 7 days
 *         id:
 *           type: string
 *           pattern: '^[a-zA-Z0-9_-]+$'
 *           description: FDA unique identifier. Only alphanumeric characters, hyphens and underscores.
 *           example: fda_alarms
 *         query:
 *           description: SQL query string for `postgres` datasources, or a Mongo query definition for `mongodb` datasources.
 *           oneOf:
 *             - type: string
 *             - $ref: '#/components/schemas/MongoQuery'
 *           example: SELECT * FROM public.alarms
 *         description:
 *           type: string
 *           description: Free text describing the FDA. If omitted, no description is stored.
 *         refreshPolicy:
 *           $ref: '#/components/schemas/RefreshPolicy'
 *         timeColumn:
 *           type: string
 *           description: >
 *             Required when `refreshPolicy.type` is `window` or `objStgConf.partition` is set. Column indicating
 *             when the data was received. In `strict` validation mode it must be explicitly projected in the
 *             query's SELECT clause (`postgres`) or projection/final `$project` (`mongodb`). For `mongodb`
 *             queries with a `window` refresh policy, it must additionally be a raw field of the source
 *             collection (in a `projection`, projected with `1` or `true`, not an alias), readable before any projection
 *             or pipeline stage runs, and hold BSON `Date` values — the window's time-range condition is
 *             evaluated on the stored documents.
 *         objStgConf:
 *           $ref: '#/components/schemas/ObjStgConf'
 *         cached:
 *           type: boolean
 *           default: true
 *           description: >
 *             If `false`, the FDA is created as only-fresh: no Parquet snapshot is maintained and every DA query
 *             runs against the source datasource. A fixed `defaultDataAccess` returning the whole FDA query result
 *             is always created (it cannot be updated or deleted). PostgreSQL only-fresh FDAs also accept custom
 *             DAs, written in PostgreSQL dialect.
 *         datasourceId:
 *           type: string
 *           default: default
 *           description: Datasource id used to resolve DB credentials for this FDA.
 *         validationMode:
 *           type: string
 *           enum: [strict, unchecked]
 *           default: strict
 *           description: >
 *             Controls synchronous validation during creation. `unchecked` skips validation and initial
 *             `defaultDataAccess` generation, useful for heavy queries.
 *         lazy:
 *           type: boolean
 *           default: false
 *           description: >
 *             If `true`, the FDA is stored `idle`: its data is not fetched and no refresh is scheduled until its
 *             first query, which waits for the fetch. From then on it follows its refresh policy. Only for
 *             cached FDAs. Always `true` for `onDemand`.
 *
 *     FdaUploadRequest:
 *       type: object
 *       description: Multipart form fields accepted by `POST /{visibility}/fdas/upload`.
 *       required: [id, file]
 *       properties:
 *         maxDownloads:
 *           type: integer
 *           minimum: 1
 *           maximum: 9007199254740991
 *           description: Lifetime download quota, supplied as a multipart form field.
 *         expirationDate:
 *           type: string
 *           format: date-time
 *           description: Future timestamp with timezone. Mutually exclusive with validityPeriod.
 *         validityPeriod:
 *           type: string
 *           pattern: '^(?:(\d+)\s+)?(second|minute|hour|day|week|month|year)s?$'
 *           description: Positive human-readable duration from creation, for example 7 days, 6 weeks or 1 month. Months are fixed 30 days and years fixed 365 days, not calendar months/years. Mutually exclusive with expirationDate.
 *         id:
 *           type: string
 *           description: >
 *             FDA identifier. Allowed-character validation happens during asynchronous processing; the API
 *             accepts the value and returns `202 Accepted` even for an ultimately invalid id.
 *           example: upload_weather
 *         file:
 *           type: string
 *           format: binary
 *           description: CSV/XLS/XLSX file content (form field must be named `file`).
 *         description:
 *           type: string
 *           description: Optional FDA description.
 *         timeColumn:
 *           type: string
 *           description: >
 *             Time column name. Presence and type are validated asynchronously; the API accepts the value on
 *             upload.
 *         objStgConf:
 *           description: JSON-encoded `ObjStgConf` object, or the object itself.
 *           oneOf:
 *             - type: string
 *             - $ref: '#/components/schemas/ObjStgConf'
 *         defaultDataAccess:
 *           type: boolean
 *           description: Overrides default DA auto-creation for this upload.
 *         refreshPolicy:
 *           description: >
 *             Not allowed on uploads besides the no-op default; omit it or send `{"type":"none"}`, otherwise the
 *             request is rejected with `400 BadRequest`.
 *           oneOf:
 *             - type: string
 *             - $ref: '#/components/schemas/RefreshPolicy'
 *
 *     FdaFields:
 *       type: object
 *       description: Fields common to both FDA response representations (list item and single-FDA detail).
 *       properties:
 *         maxDownloads:
 *           type: integer
 *           nullable: true
 *           readOnly: true
 *           description: Lifetime quota; null means unlimited. Download metadata is present only on restricted FDAs.
 *         downloadsUsed:
 *           type: integer
 *           readOnly: true
 *           description: Atomically admitted download requests; independent of buffered access statistics and never reset on refresh.
 *         remainingDownloads:
 *           type: integer
 *           nullable: true
 *           readOnly: true
 *           description: Remaining admissions, or null when unlimited. Informational; the download reservation is authoritative.
 *         expirationDate:
 *           type: string
 *           format: date-time
 *           nullable: true
 *           readOnly: true
 *         downloadStatus:
 *           type: string
 *           enum: [available, expired, exhausted]
 *           readOnly: true
 *           description: Policy status, independent of fetch readiness. Does not remove access to management metadata.
 *         createdAt:
 *           type: string
 *           format: date-time
 *           readOnly: true
 *         storage:
 *           $ref: '#/components/schemas/StorageAccounting'
 *         access:
 *           $ref: '#/components/schemas/AccessAccounting'
 *         lastRefresh:
 *           $ref: '#/components/schemas/RefreshAccounting'
 *         datasourceId:
 *           type: string
 *         validationMode:
 *           type: string
 *           enum: [strict, unchecked]
 *         query:
 *           description: >
 *             SQL query string for `postgres` datasources, a Mongo query definition (see `MongoQuery`) for
 *             `mongodb` datasources, or `null` for datasource-less FDAs created from uploaded tabular files.
 *         description:
 *           type: string
 *         das:
 *           type: object
 *           description: Map of DA ids belonging to this FDA.
 *           additionalProperties: true
 *         status:
 *           type: string
 *           enum: [idle, pending, fetching, transforming, uploading, completed, failed, deleting]
 *           description: >
 *             `idle`: lazy FDA not fetched yet. `pending`: a fetch requested by a query is waiting for a fetcher.
 *         lazy:
 *           type: boolean
 *           description: Present and `true` when the FDA was created lazy.
 *         progress:
 *           type: number
 *           description: Execution progress percentage (0-100).
 *         initFetch:
 *           type: string
 *           format: date-time
 *           description: Timestamp of the current/last fetch start.
 *         lastFetch:
 *           type: string
 *           format: date-time
 *           description: Timestamp of the last completed fetch.
 *         lastFetchStartedAt:
 *           type: string
 *           format: date-time
 *           description: >
 *             Start of the last completed fetch. Incremental `onDemand` refreshes fetch from the start of its
 *             partition.
 *         refreshPolicy:
 *           $ref: '#/components/schemas/RefreshPolicy'
 *         schema:
 *           type: array
 *           description: >
 *             Columns of the Parquet that backs the FDA, with their DuckDB types. Present only for cached FDAs
 *             created in `strict` validation mode. It is re-derived from the Parquet after every successful fetch,
 *             so it keeps describing the data actually stored even when the shape of the source data changes over
 *             time. Until the first fetch completes it holds what is known at creation time: real database types
 *             introspected from the source for `postgres`, and a `null` type for `mongodb`, since a schemaless
 *             datasource has no types to introspect.
 *           items:
 *             type: object
 *             properties:
 *               name:
 *                 type: string
 *               type:
 *                 type: string
 *                 nullable: true
 *                 description: >
 *                   DuckDB type of the column, or `null` while it is not known yet.
 *
 *     StorageAccounting:
 *       type: object
 *       readOnly: true
 *       description: Final Parquet objects only; excludes staging CSV and tmp/ objects.
 *       properties:
 *         bytes:
 *           type: integer
 *         objects:
 *           type: integer
 *         partitions:
 *           type: integer
 *           description: Number of distinct partition folders; zero for non-partitioned FDAs.
 *         measuredAt:
 *           type: string
 *           format: date-time
 *
 *     AccessAccounting:
 *       type: object
 *       readOnly: true
 *       description: Successful cached queries, buffered and periodically persisted.
 *       properties:
 *         count:
 *           type: integer
 *         sinceLastFetch:
 *           type: integer
 *           description: Queries belonging to the last successful refresh generation.
 *         lastAccessAt:
 *           type: string
 *           format: date-time
 *           nullable: true
 *
 *     RefreshAccounting:
 *       type: object
 *       readOnly: true
 *       description: Cost of the last successful fetch or upload. Failed refreshes retain the previous cost.
 *       properties:
 *         durationMs:
 *           type: integer
 *         bytesFetched:
 *           type: integer
 *           description: Extracted CSV bytes including the header for database fetches, or uploaded file bytes.
 *
 *     FdaListItem:
 *       description: FDA representation returned by `GET /{visibility}/fdas` (includes `id`).
 *       allOf:
 *         - type: object
 *           properties:
 *             id:
 *               type: string
 *               example: fda_alarms
 *         - $ref: '#/components/schemas/FdaFields'
 *
 *     FdaDetail:
 *       description: >
 *         FDA representation returned by `GET /{visibility}/fdas/{fdaId}` (excludes `id`, already known from the
 *         request path).
 *       allOf:
 *         - $ref: '#/components/schemas/FdaFields'
 *
 *     Da:
 *       type: object
 *       properties:
 *         access:
 *           $ref: '#/components/schemas/AccessAccounting'
 *         id:
 *           type: string
 *           example: da_all_alarms
 *         description:
 *           type: string
 *           example: Todas las alarmas
 *         query:
 *           type: string
 *           description: >
 *             Query string, without a `FROM` clause, run over the FDA when invoking the DA. Plain SQL: any clause
 *             supported by the underlying engine can be used, including `LIKE` with wildcards.
 *           example: SELECT * LIMIT 10
 *         params:
 *           type: array
 *           description: Controls param values. If omitted, the DA has no query parameters.
 *           items:
 *             $ref: '#/components/schemas/Param'
 *         timeRange:
 *           $ref: '#/components/schemas/DaTimeRange'
 *
 *     DaTimeRange:
 *       type: object
 *       additionalProperties: false
 *       minProperties: 1
 *       description: >
 *         Names of the DA params that bound the FDA `timeColumn` in the query. When the FDA is partitioned, the
 *         values received in these params are used to read only the partitions overlapping the requested range.
 *         The query must still filter `timeColumn` with them. Partition pruning is ignored in non-partitioned FDAs,
 *         but `maxSpan` is checked in every FDA.
 *       properties:
 *         start:
 *           type: string
 *           description: Name of the param holding the lower bound of the range.
 *           example: start
 *         finish:
 *           type: string
 *           description: Name of the param holding the upper bound of the range.
 *           example: finish
 *         maxSpan:
 *           type: string
 *           description: >
 *             Maximum width allowed between the `start` and `finish` values of each request, as an amount and a
 *             unit (`hour`, `day`, `week`, `month` or `year`), with calendar arithmetic in UTC. Requires both
 *             `start` and `finish`, declared as `DateTime` params. If `finish` is not sent, the current time is
 *             used; if `start` is not sent, or the window is wider or `finish` is before `start`, the request
 *             fails with `400 InvalidQueryParam`.
 *           example: 3 months
 *
 *     DaCreateRequest:
 *       type: object
 *       additionalProperties: false
 *       required: [id, query]
 *       properties:
 *         id:
 *           type: string
 *           pattern: '^[a-zA-Z0-9_-]+$'
 *           description: DA identifier, unique within the associated FDA.
 *         description:
 *           type: string
 *         query:
 *           type: string
 *         params:
 *           type: array
 *           items:
 *             $ref: '#/components/schemas/Param'
 *         timeRange:
 *           $ref: '#/components/schemas/DaTimeRange'
 *
 *     DaUpdateRequest:
 *       type: object
 *       description: '`id` must not be included when updating a DA.'
 *       additionalProperties: false
 *       required: [query]
 *       properties:
 *         description:
 *           type: string
 *         query:
 *           type: string
 *         params:
 *           type: array
 *           items:
 *             $ref: '#/components/schemas/Param'
 *         timeRange:
 *           $ref: '#/components/schemas/DaTimeRange'
 *
 *     PostgresDatasourceConfig:
 *       type: object
 *       description: Connection configuration for a `postgres` datasource.
 *       additionalProperties: false
 *       required: [username, password, host, port, database]
 *       properties:
 *         username:
 *           type: string
 *         password:
 *           type: string
 *         host:
 *           type: string
 *         port:
 *           type: integer
 *         database:
 *           type: string
 *       example:
 *         username: postgres
 *         password: postgres
 *         host: localhost
 *         port: 5432
 *         database: trantor
 *
 *     MongoDatasourceConfig:
 *       type: object
 *       description: Connection configuration for a `mongodb` datasource.
 *       additionalProperties: false
 *       required: [uri, database]
 *       properties:
 *         uri:
 *           type: string
 *         database:
 *           type: string
 *       example:
 *         uri: 'mongodb://localhost:27017'
 *         database: trantor
 *
 *     Datasource:
 *       type: object
 *       properties:
 *         datasourceId:
 *           type: string
 *           nullable: true
 *           description: >
 *             Datasource identifier, unique within a given `Fiware-Service`. `null` means the FDA does not use a
 *             datasource (as for FDAs created from uploaded tabular files); not applicable to datasource resources
 *             themselves, which always carry an id.
 *           example: default
 *         type:
 *           type: string
 *           enum: [postgres, mongodb]
 *         config:
 *           oneOf:
 *             - $ref: '#/components/schemas/PostgresDatasourceConfig'
 *             - $ref: '#/components/schemas/MongoDatasourceConfig'
 *
 *     DatasourceCreateRequest:
 *       type: object
 *       additionalProperties: false
 *       required: [type, config]
 *       properties:
 *         datasourceId:
 *           type: string
 *           pattern: '^[a-zA-Z0-9_-]+$'
 *           default: default
 *           description: Defaults to `"default"` when not provided.
 *         type:
 *           type: string
 *           enum: [postgres, mongodb]
 *         config:
 *           oneOf:
 *             - $ref: '#/components/schemas/PostgresDatasourceConfig'
 *             - $ref: '#/components/schemas/MongoDatasourceConfig'
 *
 *     DatasourceUpdateRequest:
 *       type: object
 *       description: Fields present are validated (by opening a connection) and stored; omitted fields are left unchanged.
 *       additionalProperties: false
 *       properties:
 *         type:
 *           type: string
 *           enum: [postgres, mongodb]
 *         config:
 *           oneOf:
 *             - $ref: '#/components/schemas/PostgresDatasourceConfig'
 *             - $ref: '#/components/schemas/MongoDatasourceConfig'
 *
 *     CdaDoQueryFields:
 *       type: object
 *       required: [path, dataAccessId]
 *       properties:
 *         path:
 *           type: string
 *           example: /public/trantor/verticals/sql/fda1
 *         dataAccessId:
 *           type: string
 *           example: da1
 *         outputType:
 *           type: string
 *           enum: [json, ndjson, csv, xls]
 *           default: json
 *         pageSize:
 *           type: integer
 *         pageStart:
 *           type: integer
 *       description: >
 *         Additional `param<name>=value` fields (e.g. `parammunicipality=NA`) are forwarded as the target DA's
 *         query parameters; they are not enumerable here since their names depend on the DA being invoked.
 *
 *     CdaResult:
 *       type: object
 *       description: CDA-compatible tabular JSON structure.
 *       properties:
 *         metadata:
 *           type: array
 *           items:
 *             type: object
 *             properties:
 *               colIndex:
 *                 type: integer
 *               colName:
 *                 type: string
 *         resultset:
 *           type: array
 *           description: One array of stringified values per result row, ordered as in `metadata`.
 *           items:
 *             type: array
 *             items: {}
 *         queryInfo:
 *           type: object
 *           properties:
 *             pageStart:
 *               type: integer
 *             pageSize:
 *               type: integer
 *             totalRows:
 *               type: integer
 *       example:
 *         metadata:
 *           - colIndex: 0
 *             colName: column1
 *         resultset:
 *           - [value1, value2]
 *         queryInfo:
 *           pageStart: 0
 *           pageSize: 10
 *           totalRows: 2
 *
 *     LogLevel:
 *       type: object
 *       required: [level]
 *       properties:
 *         level:
 *           type: string
 *           enum: [INFO, WARN, ERROR, DEBUG]
 *       example:
 *         level: DEBUG
 *
 *     HealthPayload:
 *       type: object
 *       properties:
 *         status:
 *           type: string
 *           example: UP
 *         timestamp:
 *           type: string
 *           format: date-time
 *         uptimeSeconds:
 *           type: number
 *         process:
 *           type: object
 *           properties:
 *             pid:
 *               type: integer
 *             nodeVersion:
 *               type: string
 *             memory:
 *               type: object
 *               properties:
 *                 rssBytes:
 *                   type: integer
 *                 heapTotalBytes:
 *                   type: integer
 *                 heapUsedBytes:
 *                   type: integer
 *         duckdb:
 *           type: object
 *           description: Present only when the DuckDB instance has been initialised.
 *           properties:
 *             memoryLimitBytes:
 *               type: integer
 *               nullable: true
 *             memoryUsedBytes:
 *               type: integer
 *             tempStorageBytes:
 *               type: integer
 *             memoryUsageByTagBytes:
 *               type: object
 *               additionalProperties:
 *                 type: integer
 *         roles:
 *           type: object
 *           properties:
 *             apiServer:
 *               type: boolean
 *             fetcher:
 *               type: boolean
 *             syncQueries:
 *               type: boolean
 *         traffic:
 *           type: object
 *           properties:
 *             totalRequests:
 *               type: integer
 *             errorRequests:
 *               type: integer
 *             inFlightRequests:
 *               type: integer
 *             routesObserved:
 *               type: integer
 *         fiware:
 *           type: object
 *           properties:
 *             requestsWithHeaders:
 *               type: integer
 *             servicesObserved:
 *               type: integer
 *             servicePathsObserved:
 *               type: integer
 *         mongo:
 *           type: object
 *           properties:
 *             scrapeOk:
 *               type: boolean
 *             source:
 *               type: string
 *               example: live
 *             lastSuccessTimestamp:
 *               type: string
 *               format: date-time
 *             lastError:
 *               type: string
 *             fdasTotal:
 *               type: integer
 *             dasTotal:
 *               type: integer
 *             agendaJobsTotal:
 *               type: integer
 *             agendaJobsFailed:
 *               type: integer
 *             agendaJobsLocked:
 *               type: integer
 *       example:
 *         status: UP
 *         timestamp: '2026-02-16T10:15:30.123Z'
 *         uptimeSeconds: 154
 *         process:
 *           pid: 3210
 *           nodeVersion: v24.0.0
 *           memory:
 *             rssBytes: 85422080
 *             heapTotalBytes: 33230848
 *             heapUsedBytes: 19459968
 *         roles:
 *           apiServer: true
 *           fetcher: true
 *           syncQueries: false
 *         traffic:
 *           totalRequests: 105
 *           errorRequests: 3
 *           inFlightRequests: 0
 *           routesObserved: 8
 *         fiware:
 *           requestsWithHeaders: 98
 *           servicesObserved: 3
 *           servicePathsObserved: 4
 *         mongo:
 *           scrapeOk: true
 *           source: live
 *           lastSuccessTimestamp: '2026-04-06T08:52:58.595Z'
 *           fdasTotal: 2
 *           dasTotal: 1
 *           agendaJobsTotal: 0
 *           agendaJobsFailed: 0
 *           agendaJobsLocked: 0
 */
