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

import {
  retrieveDA,
  retrieveFDA,
  claimFDADownload,
  releaseFDADownload,
} from './mongo.js';
import { FDAError, storageQuotaErrorFor } from '../fdaError.js';
import { recordAccess } from '../accessTracker.js';
import { getBasicLogger } from './logger.js';
import { config } from '../fdaConfig.js';
import { getBucketNameFromService, getFDAStoragePath } from './fdaScope.js';
import {
  NO_PARQUET_FILES_MATCH_ERROR,
  UNKNOWN_COLUMN_TYPE,
  JSON_INTEGER_COLUMN_TYPES,
  DUCKDB_MEMORY_SNAPSHOT_TTL_MS,
  DUCKDB_MEMORY_TOP_TAGS,
  DEFAULT_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS,
  DUCKDB_SIZE_PATTERN,
  VALID_WINDOW_FETCH_SIZES,
} from '../constants.js';
import {
  convertRefreshIntervalToMs,
  parsePeriod,
  shiftUTCDate,
  toJsonInteger,
} from './utils.js';
import { getS3Client, listObjects } from './aws.js';
import { resolveTimeRange, selectPartitionFiles } from './partitionPruning.js';
import { buildParquetCopyQuery } from './parquetExport.js';
import fs from 'node:fs';
import path from 'node:path';

let instancePromise = null;
let instanceReady = false;
let memorySnapshot = null;
let memorySnapshotRequest = null;

const logger = getBasicLogger();

const connectionPool = [];

export async function releaseDBConnection(conn) {
  if (connectionPool.length < config.objstg.maxPoolSize) {
    // Reset connection before return to pool
    try {
      await conn.run('RESET ALL;');
      await configureConn(conn);
      connectionPool.push(conn);
    } catch (error) {
      logger.warn(
        { err: error },
        'Could not reset DuckDB connection, closing it',
      );
      await closeConnection(conn);
    }
  } else {
    // Pool full, close connection
    await closeConnection(conn);
  }
}

export async function getDBConnection() {
  const instance = await initDuckDB();

  // Reuse connection from pool if exists
  if (connectionPool.length > 0) {
    return connectionPool.pop();
  }

  // Create a new connection if pool is empty
  const conn = await instance.connect();
  await configureConn(conn);

  return conn;
}

async function logDuckDBConfig(conn) {
  const reader = await conn.runAndReadAll(`
    SELECT name, value
    FROM duckdb_settings()
    WHERE name IN (
      'memory_limit',
      'temp_directory',
      'max_temp_directory_size',
      'threads',
      'preserve_insertion_order',
      's3_uploader_max_filesize',
      'partitioned_write_max_open_files'
    )
    ORDER BY name
  `);
  const rows = reader.getRowObjects();
  logger.info('DuckDB effective configuration:');
  for (const row of rows) {
    logger.info(
      {
        setting: row.name,
        value: row.value,
      },
      'DuckDB setting',
    );
  }
}

function parseDuckDBSize(value) {
  const match = DUCKDB_SIZE_PATTERN.exec(String(value ?? '').trim());
  if (!match) {
    return null;
  }
  const exponent = match[2] ? 'KMGT'.indexOf(match[2].toUpperCase()) + 1 : 0;
  const base = match[3] ? 1024 : 1000;
  return Math.round(Number(match[1]) * base ** exponent);
}

async function readDuckDBMemory(conn) {
  const reader = await conn.runAndReadAll(`
    SELECT tag, memory_usage_bytes, temporary_storage_bytes,
      current_setting('memory_limit') AS limit_value
    FROM duckdb_memory()
  `);
  const rows = reader.getRowObjects();

  let usedBytes = 0;
  let tempBytes = 0;
  const byTag = {};
  for (const row of rows) {
    const used = Number(row.memory_usage_bytes ?? 0);
    usedBytes += used;
    tempBytes += Number(row.temporary_storage_bytes ?? 0);
    if (used > 0) {
      byTag[row.tag] = used;
    }
  }

  return {
    limitBytes: parseDuckDBSize(rows[0]?.limit_value),
    usedBytes,
    tempBytes,
    byTag,
  };
}

function formatDuckDBTags(byTag, limit = Infinity) {
  const tags = Object.entries(byTag)
    .sort((a, b) => b[1] - a[1])
    .slice(0, limit)
    .map(([tag, bytes]) => `${tag}=${bytes}`)
    .join(', ');
  return `[${tags}]`;
}

function toLogValue(value) {
  return value === null || value === undefined ? undefined : String(value);
}

export function formatDuckDBMemory(snapshot) {
  if (!snapshot) {
    return {};
  }

  return {
    duckdbLimitBytes: toLogValue(snapshot.limitBytes),
    duckdbUsedBytes: toLogValue(snapshot.usedBytes),
    duckdbTempBytes: toLogValue(snapshot.tempBytes),
    duckdbTopTags: formatDuckDBTags(snapshot.byTag, DUCKDB_MEMORY_TOP_TAGS),
  };
}

export function getDuckDBMemorySnapshot() {
  if (!instanceReady) {
    return Promise.resolve(null);
  }

  if (memorySnapshotRequest) {
    return memorySnapshotRequest;
  }

  const cacheIsFresh =
    memorySnapshot &&
    Date.now() - memorySnapshot.atMs < DUCKDB_MEMORY_SNAPSHOT_TTL_MS;
  if (cacheIsFresh) {
    return Promise.resolve(memorySnapshot.value);
  }

  memorySnapshotRequest = (async () => {
    const conn = await getDBConnection();
    try {
      const value = await readDuckDBMemory(conn);
      memorySnapshot = { atMs: Date.now(), value };
      return value;
    } finally {
      await releaseDBConnection(conn);
    }
  })()
    .catch((error) => {
      logger.debug({ err: error }, 'Could not read DuckDB memory snapshot');
      return null;
    })
    .finally(() => {
      memorySnapshotRequest = null;
    });

  return memorySnapshotRequest;
}

async function logDuckDBMemoryDump(conn, message, fields = {}) {
  try {
    const snapshot = await readDuckDBMemory(conn);
    logger.info(
      {
        ...fields,
        duckdbLimitBytes: toLogValue(snapshot.limitBytes),
        duckdbUsedBytes: toLogValue(snapshot.usedBytes),
        duckdbTempBytes: toLogValue(snapshot.tempBytes),
        duckdbTags: formatDuckDBTags(snapshot.byTag),
      },
      message,
    );
  } catch (error) {
    logger.debug({ err: error }, 'Could not dump DuckDB memory');
  }
}

function startDuckDBMemorySampler() {
  const intervalMs = Number(
    config.duckdb?.memorySampleIntervalMs ??
      DEFAULT_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS,
  );
  const peak = {
    samples: 0,
    failedSamples: 0,
    limitBytes: null,
    usedBytes: 0,
    tempBytes: 0,
    byTag: {},
  };
  const sampler = { stopped: false };
  let wake = null;

  const pause = () =>
    new Promise((resolve) => {
      const timer = setTimeout(resolve, intervalMs);
      wake = () => {
        clearTimeout(timer);
        resolve();
      };
    });

  const loop = (async () => {
    if (!instanceReady || intervalMs <= 0) {
      return;
    }
    const conn = await getDBConnection();
    try {
      while (!sampler.stopped) {
        try {
          const snapshot = await readDuckDBMemory(conn);
          peak.samples += 1;
          peak.limitBytes = snapshot.limitBytes;
          peak.tempBytes = Math.max(peak.tempBytes, snapshot.tempBytes);
          if (snapshot.usedBytes >= peak.usedBytes) {
            peak.usedBytes = snapshot.usedBytes;
            peak.byTag = snapshot.byTag;
          }
        } catch (error) {
          peak.failedSamples += 1;
          logger.debug({ err: error }, 'Could not sample DuckDB memory');
        }
        if (!sampler.stopped) {
          await pause();
        }
      }
    } finally {
      await releaseDBConnection(conn);
    }
  })().catch((error) => {
    logger.debug({ err: error }, 'Could not sample DuckDB memory');
  });

  return async () => {
    sampler.stopped = true;
    wake?.();
    await loop;
    return peak;
  };
}

function logDuckDBMemoryPeak(level, peak, message, fields) {
  if (peak.samples === 0 && peak.failedSamples === 0) {
    return;
  }
  logger[level](
    {
      ...fields,
      duckdbSamples: String(peak.samples),
      duckdbFailedSamples: String(peak.failedSamples),
      duckdbLimitBytes: toLogValue(peak.limitBytes),
      duckdbPeakUsedBytes: String(peak.usedBytes),
      duckdbPeakTempBytes: String(peak.tempBytes),
      duckdbPeakTags: formatDuckDBTags(peak.byTag),
    },
    message,
  );
}

async function createDuckDBInstance() {
  logger.debug('Initializing DuckDB global instance...');
  // Lazy import: avoid  "module is already linked" in Jest ESM/VM
  const { DuckDBInstance } = await import('@duckdb/node-api');
  const duckdbDir = String(config.duckdb?.dir || '/tmp/duckdb');
  const dbPath = path.join(duckdbDir, 'database.db');

  if (!fs.existsSync(duckdbDir)) {
    fs.mkdirSync(duckdbDir, { recursive: true });
  }

  const dbInstance = await DuckDBInstance.create(dbPath);

  // Init connection for config
  const configConn = await dbInstance.connect();

  // Apply configurable DuckDB settings
  const memoryLimit = String(config.duckdb?.memoryLimit || '1.0GB');
  const tempDir = String(config.duckdb?.tempDir || '/tmp/duckdb/temp');
  const maxTemp = String(config.duckdb?.maxTempSize || '10GB');
  const maxThreads = String(config.duckdb?.maxThreads ?? '2');
  const preserveInsertionOrder = String(
    config.duckdb?.preserveInsertionOrder ?? 'true',
  );
  const s3UploaderMaxFilesize = String(
    config.duckdb?.s3UploaderMaxFilesize || '50GB',
  );
  const partitionedWriteMaxOpenFiles = String(
    config.duckdb?.partitionedWriteMaxOpenFiles ?? '8',
  );

  if (!fs.existsSync(tempDir)) {
    fs.mkdirSync(tempDir, { recursive: true });
  }

  await configConn.run(`
      SET memory_limit='${memoryLimit}';
    `);

  await configConn.run(`
      SET temp_directory='${tempDir}';
    `);

  await configConn.run(`
      SET max_temp_directory_size='${maxTemp}';
    `);

  await configConn.run(`
      SET extension_directory = '${config.objstg.extensionsDir}';
    `);

  await configConn.run(`SET threads='${maxThreads}';`);
  await configConn.run(
    `SET preserve_insertion_order='${preserveInsertionOrder}';`,
  );

  await configConn.run('INSTALL httpfs;');
  await configConn.run('LOAD httpfs;');

  await configConn.run(
    `SET GLOBAL s3_uploader_max_filesize='${s3UploaderMaxFilesize}';`,
  );
  await configConn.run(
    `SET GLOBAL partitioned_write_max_open_files='${partitionedWriteMaxOpenFiles}';`,
  );

  // Log efective config for duckdb
  await logDuckDBConfig(configConn);

  // Common config
  await configConn.run(`
      SET s3_endpoint='${config.objstg.endpoint}';
      SET s3_url_style='path';
      SET s3_use_ssl=false;
      SET s3_access_key_id='${config.objstg.usr}';
      SET s3_secret_access_key='${config.objstg.pass}';
    `);

  if (typeof configConn.disconnect === 'function') {
    await configConn.disconnect();
  }
  logger.debug('DuckDB initialized with HTTPFS');
  instanceReady = true;
  return dbInstance;
}

function initDuckDB() {
  // Memoize the in-flight PROMISE (not just the eventual instance), so that
  // concurrent callers all await the same one-time setup instead of racing
  // each other and using the instance before extension_directory/INSTALL/
  // LOAD have finished.
  if (!instancePromise) {
    instancePromise = createDuckDBInstance().catch((error) => {
      // Allow a later call to retry instead of being stuck forever on a
      // transient failure (e.g. a network blip while installing httpfs).
      instancePromise = null;
      throw error;
    });
  }
  return instancePromise;
}

async function closePreparedStatement(stmt) {
  if (stmt && typeof stmt.close === 'function') {
    await stmt.close();
  }
}

function shouldReturnEmptyOnSchemaFallback(error) {
  const message = String(error?.message ?? error);
  return message.includes(NO_PARQUET_FILES_MATCH_ERROR);
}

function shouldTrySchemaFallback(error) {
  const message = String(error?.message ?? error);
  return message.includes(NO_PARQUET_FILES_MATCH_ERROR);
}

function normalizeStoredSchema(schema) {
  if (!Array.isArray(schema)) {
    return [];
  }

  return schema
    .filter((field) => typeof field?.name === 'string' && field.name.length > 0)
    .map(({ name, type }) => ({
      name,
      type:
        typeof type === 'string' && type.length > 0
          ? type
          : UNKNOWN_COLUMN_TYPE,
    }));
}

function buildStoredSchemaQuery(schema, userQuery) {
  const schemaFields = normalizeStoredSchema(schema);
  if (schemaFields.length === 0) {
    return null;
  }

  const selectList = schemaFields
    .map(
      ({ name, type }) =>
        `CAST(NULL AS ${type}) AS "${String(name).replaceAll('"', '""')}"`,
    )
    .join(', ');

  return `FROM (SELECT ${selectList} LIMIT 0) AS fda_schema ${userQuery.trim()}`;
}

function createEmptyPreparedStatementResult() {
  return {
    rows: [],
    streamResult: {
      stream: {
        columnNames: () => [],
        fetchChunk: async () =>
          await Promise.resolve({
            rowCount: 0,
            getRows: () => [],
          }),
      },
      close: async () => {},
    },
  };
}

function cleanDuckDBErrorMessage(error) {
  return String(error?.message ?? error)
    .split(/\n\s*\n/)[0]
    .trim();
}

async function executePreparedStatement(stmt, boundParams, streaming) {
  await stmt.bind(boundParams);

  if (streaming) {
    const stream = await stmt.stream();
    const close = async () => {
      await closePreparedStatement(stmt);
    };
    return { stream, close };
  }

  const result = await stmt.run();
  return getRowObjectsWithJsonIntegers(result);
}

async function getRowObjectsWithJsonIntegers(result) {
  const rows = await result.getRowObjectsJson();

  const columnTypes = result.columnTypes();
  const integerColumns = result
    .columnNames()
    .filter((_name, i) =>
      JSON_INTEGER_COLUMN_TYPES.has(String(columnTypes[i])),
    );

  for (const row of rows) {
    for (const column of integerColumns) {
      if (row[column] !== null) {
        row[column] = toJsonInteger(row[column]);
      }
    }
  }

  return rows;
}

async function prepareAndRunStatementWithFallback(
  conn,
  query,
  boundParams,
  { streaming, fallbackQuery },
) {
  let stmt;

  try {
    stmt = await conn.prepare(query);
    const result = await executePreparedStatement(stmt, boundParams, streaming);
    return { stmt, result };
  } catch (primaryError) {
    if (!fallbackQuery || !shouldTrySchemaFallback(primaryError)) {
      throw primaryError;
    }

    await closePreparedStatement(stmt);

    try {
      stmt = await conn.prepare(fallbackQuery);
      const result = await executePreparedStatement(
        stmt,
        boundParams,
        streaming,
      );
      return { stmt, result };
    } catch (fallbackError) {
      if (shouldReturnEmptyOnSchemaFallback(fallbackError)) {
        const emptyResult = createEmptyPreparedStatementResult();
        return {
          stmt: null,
          result: streaming ? emptyResult.streamResult : emptyResult.rows,
        };
      }

      throw fallbackError;
    }
  }
}

export async function runPreparedStatement(
  conn,
  service,
  fdaId,
  daId,
  paramValues,
  servicePath,
  streaming = false,
) {
  const method = streaming
    ? 'runPreparedStatementStream'
    : 'runPreparedStatement';
  logger.debug(
    streaming
      ? { fdaId, daId, paramValues }
      : { fdaId, daId, paramValues: JSON.stringify(paramValues) },
    `[DEBUG]: ${method}`,
  );

  const da = await retrieveDA(service, fdaId, daId, servicePath);
  if (!da?.query) {
    throw new FDAError(
      404,
      'DaNotFound',
      `DA ${daId} does not exist in FDA ${fdaId} with service ${service}.`,
    );
  }

  const fda = await retrieveFDA(service, fdaId, servicePath);
  const { objStgConf, servicePath: storedServicePath, schema, lastFetch } = fda;
  const fdaServicePath = storedServicePath ?? servicePath;

  let resolvedParams;
  try {
    validateDAParamBindings(da.query, da.params || []);
    resolvedParams = applyParams(paramValues || {}, da.params, da.timeRange);
  } catch (e) {
    throw toPreparedStatementError(e, streaming);
  }

  if (fda.downloadPolicy) {
    await claimFDADownload(fda);
  }

  let stmt;

  try {
    const boundParams = normalizeParamsForDuckDB(resolvedParams);
    const fallbackQuery = buildStoredSchemaQuery(schema, da.query);
    const files = await listPrunedPartitionFiles(
      service,
      fdaId,
      fdaServicePath,
      objStgConf?.partition,
      da.timeRange,
      resolvedParams,
    );
    const query =
      files?.length === 0 && fallbackQuery
        ? fallbackQuery
        : buildDAQuery(
            service,
            fdaId,
            da.query,
            objStgConf?.partition,
            fdaServicePath,
            files,
          );
    const prepared = await prepareAndRunStatementWithFallback(
      conn,
      query,
      boundParams,
      {
        streaming,
        fallbackQuery,
      },
    );

    stmt = prepared.stmt;
    recordAccess({
      service,
      servicePath: fdaServicePath,
      fdaId,
      daId,
      lastFetch,
    });
    return prepared.result;
  } catch (e) {
    if (streaming) {
      await closePreparedStatement(stmt);
    }
    await releaseFDADownload(fda);
    throw toPreparedStatementError(e, streaming);
  } finally {
    if (!streaming) {
      await closePreparedStatement(stmt);
    }
  }
}

function toPreparedStatementError(error, streaming) {
  if (error instanceof FDAError) {
    return error;
  }
  const action = streaming ? 'streaming' : 'running';
  return new FDAError(
    500,
    'DuckDBServerError',
    `Error ${action} the prepared statement: ${error}`,
  );
}

export async function runPreparedStatementStream(
  conn,
  service,
  fdaId,
  daId,
  paramValues,
  servicePath,
) {
  return await runPreparedStatement(
    conn,
    service,
    fdaId,
    daId,
    paramValues,
    servicePath,
    true,
  );
}

export function checkParams(params) {
  if (!params) {
    return params;
  }

  return params.map((param) => {
    if (param.type && !Object.keys(TYPE_COERCERS).includes(param.type)) {
      throw new FDAError(400, 'InvalidParam', `Invalid value in type key.`);
    }

    if (param.range) {
      checkRange(param);
    }

    if (param.enum) {
      checkEnum(param.enum);
    }

    const normalizedParam = { ...param };

    if (Object.hasOwn(param, 'default')) {
      normalizedParam.default = normalizeParamDefault(param);
    }

    return normalizedParam;
  });
}

function checkEnum(enumValues) {
  enumValues.forEach((v) => {
    if (typeof v !== 'string' && typeof v !== 'number') {
      throw new FDAError(
        400,
        'InvalidParam',
        `Values of enum param should be strings or numbers".`,
      );
    }
  });
}

function normalizeParamDefault(param) {
  let normalizedDefault = param.default;

  if (param.type) {
    normalizedDefault = isTypeOf(param.default, param.type);

    if (normalizedDefault === undefined) {
      throw new FDAError(
        400,
        'InvalidParam',
        `Default value for param "${param.name}" not of valid type (${param.type}).`,
      );
    }
  }

  if (normalizedDefault !== null) {
    checkDefaultConstraints(normalizedDefault, param);
  }

  return normalizeParamDefaultForStorage(normalizedDefault);
}

function checkDefaultConstraints(value, param) {
  if (
    param.range &&
    !param.range.some(isRelativeRangeBound) &&
    !isInRange(value, param.range)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Default value for param "${param.name}" not in valid param range [${param.range}].`,
    );
  }

  if (param.enum && !isInEnum(value, param.enum)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Default value for param "${param.name}" not in param enum [${param.enum}].`,
    );
  }
}

function checkRange(param) {
  const range = param.range;

  if (param.type === 'Boolean' || param.type === 'Text') {
    throw new FDAError(
      400,
      'InvalidParam',
      `Range is only allowed for Number and DateTime params.`,
    );
  }
  if (!Array.isArray(range)) {
    throw new FDAError(400, 'InvalidParam', `Range must be an array.`);
  }
  if (range.length > 2) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Range cant have more than two values.`,
    );
  }

  if (param.type === 'DateTime') {
    if (range.length !== 2 || range.some((bound) => !parseRangeBound(bound))) {
      throw new FDAError(
        400,
        'InvalidParam',
        `Both values of range param should be ISO 8601 DateTime strings, "now" or "<amount> <unit> ago".`,
      );
    }
  } else if (typeof range[0] !== 'number' || typeof range[1] !== 'number') {
    throw new FDAError(
      400,
      'InvalidParam',
      `Both values of range param should be of type number".`,
    );
  }

  if (
    !range.some(isRelativeRangeBound) &&
    toComparable(range[0]) > toComparable(range[1])
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `First value of range should be smaller than second value.`,
    );
  }
}

export function checkTimeRange(timeRange, params) {
  if (timeRange === undefined || timeRange === null) {
    return undefined;
  }

  if (typeof timeRange !== 'object' || Array.isArray(timeRange)) {
    throw new FDAError(400, 'InvalidParam', `timeRange must be an object.`);
  }

  const { maxSpan, ...paramBounds } = timeRange;
  const bounds = Object.keys(paramBounds);
  if (bounds.length === 0) {
    throw new FDAError(
      400,
      'InvalidParam',
      `timeRange must include "start", "finish" or both.`,
    );
  }

  const declaredParamNames = new Set(
    Array.isArray(params) ? params.map((param) => param?.name) : [],
  );
  const normalized = {};

  for (const bound of bounds) {
    if (bound !== 'start' && bound !== 'finish') {
      throw new FDAError(
        400,
        'InvalidParam',
        `Invalid timeRange field "${bound}". Only "start", "finish" and "maxSpan" are allowed.`,
      );
    }

    const paramName = timeRange[bound];
    if (typeof paramName !== 'string' || !declaredParamNames.has(paramName)) {
      throw new FDAError(
        400,
        'InvalidParam',
        `timeRange.${bound} must be the name of a param declared in DA params.`,
      );
    }

    normalized[bound] = paramName;
  }

  if (maxSpan !== undefined) {
    checkMaxSpan(maxSpan, normalized, params);
    normalized.maxSpan = maxSpan;
  }

  return normalized;
}

function checkMaxSpan(maxSpan, timeRange, params) {
  if (!parsePeriod(maxSpan)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `timeRange.maxSpan must be a period such as "3 months" (units: ${VALID_WINDOW_FETCH_SIZES.join(', ')}).`,
    );
  }

  if (!timeRange.start || !timeRange.finish) {
    throw new FDAError(
      400,
      'InvalidParam',
      `timeRange.maxSpan requires both "start" and "finish".`,
    );
  }

  const types = new Map(params.map((param) => [param.name, param.type]));
  if (
    types.get(timeRange.start) !== 'DateTime' ||
    types.get(timeRange.finish) !== 'DateTime'
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `timeRange.maxSpan requires params "${timeRange.start}" and "${timeRange.finish}" to be of type DateTime.`,
    );
  }
}

async function listPrunedPartitionFiles(
  service,
  fdaId,
  servicePath,
  partition,
  timeRange,
  resolvedParams,
) {
  if (!partition) {
    return null;
  }

  const range = resolveTimeRange(timeRange, resolvedParams);
  if (!range) {
    return null;
  }

  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const bucketName = getBucketNameFromService(service);
  const keys = await listObjects(
    s3Client,
    bucketName,
    `${getFDAStoragePath(fdaId, servicePath)}.parquet/`,
  );

  if (!keys.some((key) => key.endsWith('.parquet'))) {
    return null;
  }

  const files = selectPartitionFiles(keys, range).map(
    (key) => `s3://${bucketName}/${key}`,
  );
  logger.debug(
    { fdaId, selected: files.length, total: keys.length },
    '[DEBUG]: listPrunedPartitionFiles',
  );

  return files;
}

export function getNamedParamsFromQuery(query) {
  if (typeof query !== 'string' || query.length === 0) {
    return [];
  }

  return [...query.matchAll(/\$([A-Za-z_]\w*)/g)].map((match) => match[1]);
}

export function validateDAParamBindings(query, params) {
  const queryParamNames = new Set(getNamedParamsFromQuery(query));
  const declaredParamNames = new Set(
    Array.isArray(params)
      ? params
          .map((param) => param?.name)
          .filter((name) => typeof name === 'string' && name.length > 0)
      : [],
  );

  for (const queryParamName of queryParamNames) {
    if (!declaredParamNames.has(queryParamName)) {
      throw new FDAError(
        400,
        'InvalidQueryParam',
        `Query param "${queryParamName}" must be declared in DA params.`,
      );
    }
  }
}

function normalizeParamDefaultForStorage(value) {
  if (value instanceof Date) {
    return value.toISOString();
  }

  return value;
}

function applyParams(reqParams, params, timeRange) {
  logger.debug({ params }, '[DEBUG]: applyParams start');

  if (!Array.isArray(params) || params.length === 0) {
    return {};
  }

  const now = new Date();
  const validated = {};

  for (const param of params) {
    const rawValue = resolveRequestedParamValue(reqParams, param);
    if (rawValue === undefined) {
      continue;
    }

    const value = coerceParamValue(rawValue, param);
    assertParamConstraints(value, param, now);

    validated[param.name] =
      param.type === 'Number' && isUnsafeIntegerString(rawValue)
        ? BigInt(rawValue.trim())
        : value;
  }

  if (timeRange?.maxSpan) {
    assertTimeRangeSpan(validated, timeRange, now);
  }

  return validated;
}

function assertTimeRangeSpan(values, timeRange, now) {
  const start = values[timeRange.start];
  if (!(start instanceof Date)) {
    throw invalidQueryParamError(
      `Param "${timeRange.start}" is required by timeRange.maxSpan.`,
    );
  }

  const finish =
    values[timeRange.finish] instanceof Date ? values[timeRange.finish] : now;
  if (finish < start) {
    throw invalidQueryParamError(
      `Param "${timeRange.finish}" must not be before param "${timeRange.start}".`,
    );
  }

  const { amount, unit } = parsePeriod(timeRange.maxSpan);
  if (finish > shiftUTCDate(start, amount, unit)) {
    throw invalidQueryParamError(
      `Params "${timeRange.start}" and "${timeRange.finish}" span more than timeRange.maxSpan (${timeRange.maxSpan}).`,
    );
  }
}

function invalidQueryParamError(description) {
  return new FDAError(400, 'InvalidQueryParam', description);
}

function resolveRequestedParamValue(reqParams, param) {
  const value = reqParams[param.name];
  const isMissing = value === undefined || value === null;

  if (isMissing && param.required) {
    throw invalidQueryParamError(`Missing required param "${param.name}".`);
  }

  if (isMissing && param.default !== undefined) {
    return param.default;
  }

  return value;
}

function coerceParamValue(value, param) {
  if (!param.type) {
    return value;
  }

  const coerced = isTypeOf(value, param.type);
  if (coerced === undefined) {
    throw invalidQueryParamError(
      `Param "${param.name}" not of valid type (${param.type}).`,
    );
  }

  return coerced;
}

function assertParamConstraints(value, param, now) {
  if (value === null) {
    return;
  }

  if (param.range && !isInRange(value, param.range, now)) {
    throw invalidQueryParamError(
      `Param "${param.name}" not in valid param range [${param.range}].`,
    );
  }

  if (param.enum && !isInEnum(value, param.enum)) {
    throw invalidQueryParamError(
      `Param "${param.name}" not in param enum [${param.enum}].`,
    );
  }
}

function normalizeParamsForDuckDB(params) {
  const normalized = {};

  for (const [key, value] of Object.entries(params)) {
    let normalizedValue = value;

    if (normalizedValue instanceof Date) {
      normalizedValue = normalizedValue.toISOString();
    }

    if (typeof normalizedValue === 'boolean') {
      normalizedValue = normalizedValue ? 1 : 0;
    }

    normalized[key] = normalizedValue;
  }

  return normalized;
}

export function resolveDAParams(reqParams, params, timeRange) {
  return applyParams(reqParams, params, timeRange);
}

const TYPE_COERCERS = {
  Number: (v) => {
    if (typeof v === 'string' && v.trim() === '') {
      return undefined;
    }

    const num = Number(v);
    if (Number.isFinite(num)) {
      return num;
    }

    return undefined;
  },
  Boolean: (v) => {
    if (v === true || v === false) {
      return v;
    }
    if (v === 'true' || v === '1') {
      return true;
    }
    if (v === 'false' || v === '0') {
      return false;
    }
    return undefined;
  },
  Text: (v) => (v == null ? undefined : String(v)),
  DateTime: (v) => {
    if (v instanceof Date) {
      return Number.isNaN(v.getTime()) ? undefined : v;
    }

    if (typeof v !== 'string') {
      return undefined;
    }
    let decoded;
    try {
      decoded = decodeURIComponent(v);
    } catch {
      return undefined;
    }

    // strict ISO 8601 (UTC or offset)
    const ISO_8601 =
      /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

    if (!ISO_8601.test(decoded)) {
      return undefined;
    }

    const date = new Date(decoded);
    return Number.isNaN(date.getTime()) ? undefined : date;
  },
};

function isUnsafeIntegerString(value) {
  return (
    typeof value === 'string' &&
    /^-?\d+$/.test(value.trim()) &&
    !Number.isSafeInteger(Number(value))
  );
}

function isTypeOf(value, type) {
  if (value === null) {
    return null;
  }

  const coercer = TYPE_COERCERS[type];
  if (!coercer) {
    throw new FDAError(
      400,
      'InvalidQueryParam',
      `Invalid type value in params.`,
    );
  }

  return coercer(value);
}

function toComparable(value) {
  if (value instanceof Date) {
    return value.getTime();
  }
  if (typeof value === 'string') {
    const date = isTypeOf(value, 'DateTime');
    if (date instanceof Date) {
      return date.getTime();
    }
  }
  return value;
}

function parseRangeBound(bound) {
  if (typeof bound !== 'string') {
    return undefined;
  }

  const trimmed = bound.trim();
  if (trimmed === 'now') {
    return { amount: 0, unit: 'day' };
  }

  const date = isTypeOf(trimmed, 'DateTime');
  if (date instanceof Date) {
    return { date };
  }

  const suffix = ' ago';
  return trimmed.endsWith(suffix)
    ? parsePeriod(trimmed.slice(0, -suffix.length))
    : undefined;
}

function isRelativeRangeBound(bound) {
  const parsed = parseRangeBound(bound);
  return parsed !== undefined && parsed.date === undefined;
}

function resolveRangeBound(bound, now) {
  const parsed = parseRangeBound(bound);
  if (!parsed) {
    return toComparable(bound);
  }
  if (parsed.date) {
    return parsed.date.getTime();
  }
  return shiftUTCDate(now, -parsed.amount, parsed.unit).getTime();
}

function isInRange(value, range, now = new Date()) {
  const comparable = toComparable(value);
  return (
    comparable >= resolveRangeBound(range[0], now) &&
    comparable <= resolveRangeBound(range[1], now)
  );
}

function isInEnum(value, enumValues) {
  return enumValues.includes(value);
}

export async function toParquet(
  conn,
  originPath,
  resultPath,
  timeColumn,
  partitionType,
  compression,
) {
  logger.debug({ resultPath }, '[DEBUG]: toParquet');

  try {
    return await copyQueryToParquet(
      conn,
      `SELECT * FROM read_csv_auto('s3://${originPath}', delim = ',', quote = '"', escape = '"')`,
      resultPath,
      timeColumn,
      partitionType,
      compression,
    );
  } catch (e) {
    logger.error?.('Error converting CSV to Parquet: ', e);
    if (e instanceof FDAError) {
      throw e;
    }
    if (
      e.message?.includes('Conversion Error') &&
      e.message?.includes('TIMESTAMP')
    ) {
      throw new FDAError(
        400,
        'InvalidTimeColumn',
        `Column "${timeColumn}" cannot be interpreted as a timestamp.`,
      );
    }

    throw new FDAError(500, 'ParquetError', cleanDuckDBErrorMessage(e));
  }
}

export async function copyQueryToParquet(
  conn,
  sourceQuery,
  resultPath,
  timeColumn,
  partitionType,
  compression,
) {
  logger.debug({ resultPath }, '[DEBUG]: copyQueryToParquet');

  const copyQuery = buildParquetCopyQuery(
    sourceQuery,
    `s3://${resultPath}`,
    timeColumn,
    partitionType,
    compression,
    config.duckdb?.sortPartitionedExports ?? true,
  );

  await logDuckDBMemoryDump(conn, 'DuckDB memory before Parquet export', {
    resultPath,
  });

  const stopSampler = startDuckDBMemorySampler();
  try {
    const result = await conn.run(copyQuery);
    logDuckDBMemoryPeak(
      'info',
      await stopSampler(),
      'DuckDB memory peak during Parquet export',
      { resultPath },
    );
    return result;
  } catch (e) {
    logDuckDBMemoryPeak(
      'warn',
      await stopSampler(),
      'DuckDB memory peak during failed Parquet export',
      { resultPath },
    );
    throw storageQuotaErrorFor(e, resultPath.split('/')[0]) ?? e;
  }
}

export function refreshIntervalPartitionCheck(refreshInterval, partition) {
  logger.debug({ partition }, '[DEBUG]: refreshIntervalPartitionCheck');

  if (!partition || partition === 'none') {
    return true;
  }

  const partitionSizes = {
    // Use the longest possible duration for each calendar partition.
    year: 366 * 24 * 60 * 60 * 1000,
    month: 31 * 24 * 60 * 60 * 1000,
    week: 7 * 24 * 60 * 60 * 1000,
    day: 24 * 60 * 60 * 1000,
  };

  const partitionMs = partitionSizes[partition];
  if (!partitionMs) {
    return false; // Invalid partition type
  }

  // Convert refreshInterval to milliseconds
  const refreshIntervalMs = convertRefreshIntervalToMs(refreshInterval);
  if (refreshIntervalMs === null) {
    return false; // Invalid format
  }

  return refreshIntervalMs <= partitionMs;
}

export function buildDAQuery(
  service,
  fdaId,
  userQuery,
  partition,
  servicePath,
  files,
) {
  logger.debug({ fdaId }, '[DEBUG]: buildDAQuery');
  if (!userQuery || typeof userQuery !== 'string') {
    throw new FDAError(400, 'BadRequest', 'Invalid DA query');
  }

  if (/^\s*from\b/i.test(userQuery)) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      'DA query must not include FROM clause at start. It is managed internally.',
    );
  }

  const trimmed = userQuery.trim();

  const objectKey = getFDAStoragePath(fdaId, servicePath);
  const bucketName = getBucketNameFromService(service);
  const parquetPath = `s3://${bucketName}/${objectKey}`;

  if (partition && Array.isArray(files) && files.length > 0) {
    const fileList = files
      .map((file) => `'${file.replaceAll("'", "''")}'`)
      .join(', ');
    return `FROM read_parquet([${fileList}], hive_partitioning = true, union_by_name = true) ${trimmed}`;
  }

  if (partition) {
    return `FROM read_parquet('${parquetPath}.parquet/**/*.parquet', union_by_name = true) ${trimmed}`;
  } else {
    return `FROM read_parquet('${parquetPath}.parquet') ${trimmed}`;
  }
}

export function extractDate(path) {
  const year = path.match(/year=(\d{4})/)?.[1];
  const month = path.match(/month=(\d{1,2})/)?.[1];
  const day = path.match(/day=(\d{1,2})/)?.[1];
  const weekMatch = path.match(/week=(\d{4})-(\d{1,2})/);

  const week = weekMatch?.[2]; // second group = week number

  if (year && month && day) {
    return new Date(Date.UTC(year, month - 1, day));
  }

  if (year && month) {
    return new Date(Date.UTC(year, month - 1, 1));
  }

  if (year && week) {
    const d = new Date(Date.UTC(year, 0, 1 + (week - 1) * 7));
    const dayNum = d.getUTCDay() || 7;
    d.setUTCDate(d.getUTCDate() + 4 - dayNum);
    return d;
  }

  return null;
}

export async function validateDAQuery(
  conn,
  service,
  fdaId,
  userQuery,
  servicePath,
) {
  const { objStgConf = {}, schema } =
    (await retrieveFDA(service, fdaId, servicePath)) || {};
  const schemaQuery = buildStoredSchemaQuery(schema, userQuery);

  if (schemaQuery) {
    let schemaStmt;
    try {
      schemaStmt = await conn.prepare(schemaQuery);
      return;
    } catch (schemaError) {
      throw new FDAError(
        400,
        'InvalidDAQuery',
        `DA query is not compatible with FDA ${fdaId}: ${cleanDuckDBErrorMessage(schemaError)}`,
      );
    } finally {
      if (schemaStmt && typeof schemaStmt.close === 'function') {
        await schemaStmt.close();
      }
    }
  }

  const query = buildDAQuery(
    service,
    fdaId,
    userQuery,
    objStgConf?.partition,
    servicePath,
  );

  let stmt;
  try {
    stmt = await conn.prepare(query);
  } catch (e) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      `DA query is not compatible with FDA ${fdaId}: ${cleanDuckDBErrorMessage(e)}`,
    );
  } finally {
    if (stmt && typeof stmt.close === 'function') {
      await stmt.close();
    }
  }
}

async function configureConn(conn) {
  await conn.run('LOAD httpfs;');
  await conn.run(`
    SET s3_endpoint='${config.objstg.endpoint}';
    SET s3_url_style='path';
    SET s3_use_ssl=false;
    SET s3_access_key_id='${config.objstg.usr}';
    SET s3_secret_access_key='${config.objstg.pass}';
  `);
}

async function closeConnection(conn) {
  if (typeof conn.disconnect === 'function') {
    await conn.disconnect();
  } else if (typeof conn.disconnectSync === 'function') {
    conn.disconnectSync();
  }
}
