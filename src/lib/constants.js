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

// Single source of truth for enum-like constants shared across src/lib and src/routes.

// Logging
export const LOG_LEVELS = ['INFO', 'WARN', 'ERROR', 'DEBUG'];

// Datasources
export const DEFAULT_DATASOURCE_ID = 'default';
export const SUPPORTED_DATASOURCE_TYPES = new Set(['postgres', 'mongodb']);

// Data Accesses
export const DEFAULT_DATA_ACCESS_ID = 'defaultDataAccess';

// Allowlist of read-only MongoDB aggregation pipeline stages
export const ALLOWED_MONGO_AGGREGATION_STAGES = new Set([
  '$match',
  '$project',
  '$addFields',
  '$set',
  '$unset',
  '$group',
  '$sort',
  '$limit',
  '$skip',
  '$unwind',
  '$count',
  '$facet',
  '$bucket',
  '$bucketAuto',
  '$sample',
  '$replaceRoot',
  '$replaceWith',
  '$sortByCount',
  '$geoNear',
  '$redact',
]);

// Stages whose value contains nested sub-pipelines that must themselves
// be validated against ALLOWED_MONGO_AGGREGATION_STAGES
export const NESTED_SUBPIPELINE_MONGO_STAGES = new Set(['$facet']);

// FDA validation modes
export const FDA_VALIDATION_MODE_STRICT = 'strict';
export const FDA_VALIDATION_MODE_UNCHECKED = 'unchecked';
export const VALIDATION_MODES = [
  FDA_VALIDATION_MODE_STRICT,
  FDA_VALIDATION_MODE_UNCHECKED,
];

// Visibility
export const VALID_VISIBILITIES = ['public', 'private'];
export const VALID_VISIBILITIES_SET = new Set(VALID_VISIBILITIES);

// Refresh policy / fresh window fetch sizes
export const VALID_REFRESH_POLICY_TYPES = [
  'none',
  'interval',
  'window',
  'onDemand',
];

export const FDA_ON_DEMAND_PENDING_TIMEOUT_MS = 10 * 60 * 1000;

export const FDA_REFRESH_IN_PROGRESS_STATUSES = [
  'pending',
  'fetching',
  'transforming',
  'uploading',
];

export const VALID_WINDOW_FETCH_SIZES = [
  'hour',
  'day',
  'week',
  'month',
  'year',
];

export const FETCH_LOCK_LEASE_MS = 10 * 60 * 1000;

// Scheduled refresh job types
export const SCHEDULED_REFRESHES = {
  'refresh-fda-recurring': 'recurring',
  'consistency-refresh-fda-recurring': 'consistency',
};

// Fixed-length duration units
export const DURATION_UNITS_MS = Object.freeze({
  second: 1000,
  minute: 60 * 1000,
  hour: 60 * 60 * 1000,
  day: 24 * 60 * 60 * 1000,
  week: 7 * 24 * 60 * 60 * 1000,
  month: 30 * 24 * 60 * 60 * 1000,
  year: 365 * 24 * 60 * 60 * 1000,
});

// Storage partitions
export const PARTITION_TYPES = ['day', 'week', 'month', 'year', 'none'];

// Output formats
export const VALID_OUTPUT_TYPES = ['ndjson', 'json', 'csv', 'xls'];
export const DEFAULT_OUTPUT_TYPE = 'ndjson';
export const LEGACY_DEFAULT_OUTPUT_TYPE = 'json';
export const QUERY_STYLE_OUTPUT_TYPES = [
  'json',
  'ndjson',
  'csv',
  'xls',
  'cda',
  'sql',
];

// Supported MIME types for /data, listed in server-default preference order.
export const DATA_CONTENT_TYPES = [
  'application/json',
  'application/x-ndjson',
  'text/csv',
  'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  'application/vnd.ms-excel',
  'application/vnd.fiware.cda+json',
  'application/sql',
];

// Error messages
export const NO_PARQUET_FILES_MATCH_ERROR =
  'No files found that match the pattern';

// Default column type for schemaless datasources
export const UNKNOWN_COLUMN_TYPE = 'VARCHAR';

// Supported MIME types for /data, listed in server-default preference order.
export const JSON_INTEGER_COLUMN_TYPES = new Set([
  'BIGINT',
  'HUGEINT',
  'UBIGINT',
  'UHUGEINT',
]);

// Maximum number of keys to delete in a single S3 request. This is a limitation of the S3 API.
export const MAX_KEYS_PER_REQUEST = 1000;

// Pattern to detect storage quota errors from MinIO S3 server responses
export const STORAGE_QUOTA_PATTERN =
  /XMinioAdminBucketQuotaExceeded|bucket quota exceeded/i;

// Time constants for partition pruning
export const DAY_MS = 24 * 60 * 60 * 1000;
export const WEEK_MS = 7 * DAY_MS;
export const RANGE_MARGIN_MS = DAY_MS;

// DuckDB memory observability
export const DUCKDB_MEMORY_SNAPSHOT_TTL_MS = 5000;
export const DUCKDB_MEMORY_TOP_TAGS = 5;
export const DEFAULT_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS = 250;
export const DUCKDB_SIZE_PATTERN = /^([\d.]+)\s*(?:([KMGT])(i?)B|B|bytes)?$/i;
