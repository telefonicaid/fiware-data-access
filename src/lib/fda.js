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

import { PassThrough, Transform } from 'node:stream';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { getAgenda, keepAlive } from './jobs.js';
import {
  runPreparedStatement,
  runPreparedStatementStream,
  getDBConnection,
  releaseDBConnection,
  toParquet,
  copyQueryToParquet,
  checkParams,
  checkTimeRange,
  validateDAParamBindings,
  resolveDAParams,
  validateDAQuery,
  extractDate,
  refreshIntervalPartitionCheck,
} from './utils/db.js';
import {
  uploadTable,
  runPgQuery,
  createPgCursorReader,
  validatePostgresDatasourceConnection,
  validatePostgresQuery,
} from './utils/pg.js';
import {
  getS3Client,
  newUpload,
  getObjectBuffer,
  dropFile,
  moveObject,
  listObjects,
  listObjectsWithSize,
  dropFiles,
} from './utils/aws.js';
import {
  createFDAMongo,
  regenerateFDA,
  updateFDAFields,
  retrieveFDAs,
  retrieveFDA,
  storeDA,
  removeFDA,
  retrieveDAs,
  retrieveDA,
  updateDA,
  removeDA,
  updateFDAStatus,
  updateFDASchema,
  updateFDAStorage,
  claimFDAForFetch,
  renewFetchLock,
  releaseFetchLock,
  claimFDAForDeletion,
  claimFDADownload,
  releaseFDADownload,
  claimOnDemandRefresh,
  releaseOnDemandRefresh,
  createDatasource,
  retrieveDatasources,
  retrieveDatasource,
  updateDatasource,
  removeDatasource,
  countFDAsUsingDatasource,
  validateMongoDatasourceConnection,
  createMongoCursorReader,
  runMongoQuery,
  validateMongoQuery,
  assertAllowedMongoAggregationStage,
} from './utils/mongo.js';
import { getMongoDeclaredColumns } from './utils/mongoQuery.js';
import {
  normalizeForSerialization,
  getWindowDate,
  assertFreshQueriesEnabled,
  acquireFreshQuerySlot,
  convertRefreshIntervalToMs,
  parseUploadedFile,
  escapeCsvValue,
  writeNdjsonLine,
  writeTextChunk,
  writeCsvHeader,
  toRowObject,
  normalizeVisibility,
  toFDAApiResponse,
  processFetchSize,
} from './utils/utils.js';
import { createSqlDump, unsupportedSqlOutputError } from './utils/sqlDump.js';
import {
  buildFDAJobFilter,
  buildFDAJobCancelFilter,
  getBucketNameFromService,
  getFDAStoragePath,
  normalizeServicePath,
} from './utils/fdaScope.js';
import { config } from './fdaConfig.js';
import { FDAError, storageQuotaErrorFor } from './fdaError.js';
import { normalizeDownloadPolicy } from './utils/downloadPolicy.js';
import { extname } from 'node:path';

import { getBasicLogger } from './utils/logger.js';
import {
  DEFAULT_DATASOURCE_ID,
  DEFAULT_DATA_ACCESS_ID,
  SUPPORTED_DATASOURCE_TYPES,
  FDA_VALIDATION_MODE_STRICT,
  FDA_VALIDATION_MODE_UNCHECKED,
  VALIDATION_MODES,
  VALID_REFRESH_POLICY_TYPES,
  VALID_WINDOW_FETCH_SIZES,
  DURATION_UNITS_MS,
  PARTITION_TYPES,
  UNKNOWN_COLUMN_TYPE,
  FDA_REFRESH_IN_PROGRESS_STATUSES,
  FDA_ON_DEMAND_PENDING_TIMEOUT_MS,
  FETCH_LOCK_LEASE_MS,
} from './constants.js';
const logger = getBasicLogger();
const TIME_COLUMN_NAME_PATTERN = /^\w+$/;

const FRESH_CURSOR_BATCH_SIZE = 250;

function assertSupportedDatasourceType(type) {
  if (!SUPPORTED_DATASOURCE_TYPES.has(type)) {
    throw new FDAError(
      400,
      'UnsupportedDatasourceType',
      `Datasource type ${type} is not supported for this operation`,
    );
  }
}

export function validateMongoFDAContract(query, timeColumn, refreshPolicy) {
  validateBasicQueryStructure(query);

  const { collection, filter, projection, aggregation } = query;
  validateCollection(collection);

  const queryType = determineQueryType(filter, aggregation);

  if (queryType === 'find') {
    validateFindQuery(filter, projection, timeColumn, refreshPolicy);
  } else if (queryType === 'aggregation') {
    validateAggregationQuery(aggregation, timeColumn);
  }
}

// Helper functions to reduce complexity
function validateBasicQueryStructure(query) {
  if (!query || typeof query !== 'object' || Array.isArray(query)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA query must be a JSON object',
    );
  }
}

function validateCollection(collection) {
  if (!collection || typeof collection !== 'string') {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA query requires a non-empty collection field',
    );
  }
}

function determineQueryType(filter, aggregation) {
  const hasFindQuery = filter !== undefined;
  const hasAggregationQuery = aggregation !== undefined;

  if (hasFindQuery === hasAggregationQuery) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA query must define either filter or aggregation',
    );
  }

  return hasFindQuery ? 'find' : 'aggregation';
}

function validateFindQuery(filter, projection, timeColumn, refreshPolicy) {
  validateFilter(filter);
  validateProjection(projection);
  validateTimeColumnInProjection(timeColumn, projection);
  validateWindowTimeColumnIsRawField(timeColumn, projection, refreshPolicy);
}

function validateFilter(filter) {
  if (filter === null || typeof filter !== 'object' || Array.isArray(filter)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA filter must be a JSON object',
    );
  }
}

function validateProjection(projection) {
  if (
    projection !== undefined &&
    (projection === null ||
      typeof projection !== 'object' ||
      Array.isArray(projection))
  ) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA projection must be an object',
    );
  }
}

function validateTimeColumnInProjection(timeColumn, projection) {
  if (timeColumn && projection && !(timeColumn in projection)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA timeColumn must be included in projection',
    );
  }
}

function validateWindowTimeColumnIsRawField(
  timeColumn,
  projection,
  refreshPolicy,
) {
  if (refreshPolicy?.type !== 'window' || !timeColumn || !projection) {
    return;
  }

  const value = projection[timeColumn];
  if (value !== 1 && value !== true) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo window FDA timeColumn must be a raw field projected with 1 or true, not an alias or expression',
    );
  }
}

function validateAggregationQuery(aggregation, timeColumn) {
  if (!Array.isArray(aggregation) || aggregation.length === 0) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA aggregation must be a non-empty array',
    );
  }

  for (const stage of aggregation) {
    assertAllowedMongoAggregationStage(stage);
  }

  validateTimeColumnInAggregationProjection(timeColumn, aggregation);
}

function validateTimeColumnInAggregationProjection(timeColumn, aggregation) {
  if (!timeColumn) {
    return;
  }

  const finalStage = aggregation[aggregation.length - 1];
  const finalProjectStage = finalStage?.$project;

  if (!finalProjectStage) {
    return;
  }

  if (
    finalProjectStage === null ||
    typeof finalProjectStage !== 'object' ||
    Array.isArray(finalProjectStage)
  ) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA final $project stage must be an object',
    );
  }

  if (!(timeColumn in finalProjectStage)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA timeColumn must be included in final aggregation $project stage',
    );
  }
}

async function resolveDatasource(service, datasourceId) {
  const ds = await retrieveDatasource(service, datasourceId);
  if (!ds) {
    throw new FDAError(
      404,
      'DatasourceNotFound',
      `Datasource ${datasourceId} not found for service ${service}`,
    );
  }

  assertSupportedDatasourceType(ds.type);
  return ds;
}

async function validateDatasourceConnection(type, dsConfig) {
  assertSupportedDatasourceType(type);

  if (type === 'postgres') {
    await validatePostgresDatasourceConnection(dsConfig);
  } else {
    await validateMongoDatasourceConnection(dsConfig);
  }
}

export async function createDatasourceForService(
  service,
  datasourceId,
  type,
  dsConfig,
) {
  await validateDatasourceConnection(type, dsConfig);
  await createDatasource(service, datasourceId, type, dsConfig);
}

export function getDatasourcesForService(service) {
  return retrieveDatasources(service);
}

export async function getDatasourceForService(service, datasourceId) {
  const ds = await retrieveDatasource(service, datasourceId);
  if (!ds) {
    throw new FDAError(
      404,
      'DatasourceNotFound',
      `Datasource ${datasourceId} not found for service ${service}`,
    );
  }
  return ds;
}

export async function updateDatasourceForService(
  service,
  datasourceId,
  type,
  dsConfig,
) {
  if (type !== undefined || dsConfig !== undefined) {
    const current = await getDatasourceForService(service, datasourceId);
    await validateDatasourceConnection(
      type ?? current.type,
      dsConfig ?? current.config,
    );
  }

  await updateDatasource(service, datasourceId, type, dsConfig);
}

export async function deleteDatasourceForService(service, datasourceId) {
  const usedBy = await countFDAsUsingDatasource(service, datasourceId);
  if (usedBy > 0) {
    throw new FDAError(
      409,
      'DatasourceInUse',
      `Datasource ${datasourceId} is being used by ${usedBy} FDA(s) in service ${service}`,
    );
  }

  await removeDatasource(service, datasourceId);
}

const CSV_CONTENT_TYPE = 'text/csv; charset=utf-8';

const STREAM_FORMATS = {
  ndjson: {
    headers: { 'Content-Type': 'application/x-ndjson' },
    writeRows: writeNdjsonRows,
  },
  csv: {
    headers: {
      'Content-Type': CSV_CONTENT_TYPE,
      'Content-Disposition': 'attachment; filename="results.csv"',
    },
    writeRows: writeCsvRows,
  },
  sql: {
    headers: {
      'Content-Type': 'application/sql; charset=utf-8',
      'Content-Disposition': 'attachment; filename="results.sql"',
    },
    writeRows: writeSqlRows,
  },
};

export async function getFDAs(service, visibility, servicePath) {
  const fdas = await retrieveFDAs(service);
  const normalizedServicePath = normalizeServicePath(servicePath);

  if (visibility === undefined) {
    return fdas
      .filter(
        (fda) =>
          normalizeServicePath(fda.servicePath) === normalizedServicePath,
      )
      .map((fda) => toFDAApiResponse(fda, { includeId: true }));
  }

  const normalizedVisibility = normalizeVisibility(visibility);

  return fdas
    .filter(
      (fda) =>
        normalizeVisibility(fda.visibility) === normalizedVisibility &&
        normalizeServicePath(fda.servicePath) === normalizedServicePath,
    )
    .map((fda) => toFDAApiResponse(fda, { includeId: true }));
}

export async function getFDA(service, fdaId, visibility, servicePath) {
  const normalizedServicePath = normalizeServicePath(servicePath);

  if (visibility === undefined) {
    const fda = await getStoredFDA(service, fdaId, normalizedServicePath);
    return toFDAApiResponse(fda, { includeId: false });
  }

  const fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
  return toFDAApiResponse(fda, { includeId: false });
}

export async function executeQuery({
  service,
  visibility,
  servicePath,
  params,
}) {
  const { fdaId, daId, ...rest } = params;
  const fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);

  if (fda.cached === false) {
    return executeFreshQuery({
      fda,
      service,
      servicePath,
      fdaId,
      daId,
      params: rest,
    });
  }

  await ensureFDAReadyForQuery(fda, daId, service);

  const conn = await getDBConnection();

  try {
    const rows = await runPreparedStatement(
      conn,
      service,
      fdaId,
      daId,
      rest,
      servicePath,
    );

    return normalizeForSerialization(rows);
  } finally {
    await releaseDBConnection(conn);
  }
}

export async function executeQueryStream({
  service,
  visibility,
  servicePath,
  params,
  req,
  res,
  format = 'ndjson',
  sqlOptions,
}) {
  const { fdaId, daId, ...rest } = params;
  const fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
  const sqlDump = format === 'sql';

  if (sqlDump && fda.cached !== false) {
    throw unsupportedSqlOutputError();
  }

  const source =
    fda.cached === false
      ? await createFreshRowSource({
          fda,
          service,
          servicePath,
          fdaId,
          daId,
          params: rest,
          req,
          sqlDump,
        })
      : await createCachedRowSource({
          fda,
          service,
          servicePath,
          daId,
          params: rest,
          req,
        });

  const { headers, writeRows } = STREAM_FORMATS[format];
  for (const [name, value] of Object.entries(headers)) {
    res.setHeader(name, value);
  }

  try {
    await writeRows(res, source, { fdaId, daId, sqlOptions });
  } catch (e) {
    if (!res.headersSent) {
      Object.keys(headers).forEach((name) => res.removeHeader(name));
      await releaseFDADownload(fda);
    }
    throw e;
  } finally {
    await source.close();
  }

  return res.end();
}

async function* readRowChunks(source) {
  for (
    let rows = await source.readNextRows();
    rows.length > 0;
    rows = await source.readNextRows()
  ) {
    yield rows;
  }
}

async function writeNdjsonRows(res, source) {
  for await (const rows of readRowChunks(source)) {
    for (const row of rows) {
      const rowObj = source.columnNames
        ? toRowObject(row, source.columnNames)
        : row;
      await writeNdjsonLine(res, rowObj);
    }
  }
}

async function writeCsvRows(res, source) {
  let csvColumns;
  for await (const rows of readRowChunks(source)) {
    if (!csvColumns) {
      csvColumns = source.columnNames ?? Object.keys(rows[0] ?? {});
      await writeCsvHeader(res, csvColumns);
    }

    for (const row of rows) {
      const csvLine = source.columnNames
        ? row.map((cell) => escapeCsvValue(cell)).join(',') + '\n'
        : csvColumns.map((column) => escapeCsvValue(row[column])).join(',') +
          '\n';
      await writeTextChunk(res, csvLine);
    }
  }
}

function defaultSqlDumpTable(fdaId, daId) {
  return daId === DEFAULT_DATA_ACCESS_ID ? fdaId : `${fdaId}_${daId}`;
}

async function writeSqlRows(res, source, { fdaId, daId, sqlOptions }) {
  const dump = createSqlDump({
    ...sqlOptions,
    columns: source.columns,
    table: sqlOptions?.table ?? defaultSqlDumpTable(fdaId, daId),
  });

  let rows = await source.readNextRows();
  await writeTextChunk(res, dump.preamble);
  for (; rows.length > 0; rows = await source.readNextRows()) {
    await writeTextChunk(res, dump.rows(rows));
  }
  await writeTextChunk(res, dump.epilogue);
}

async function createCachedRowSource({
  fda,
  service,
  servicePath,
  daId,
  params,
  req,
}) {
  await ensureFDAReadyForQuery(fda, daId, service);

  const conn = await getDBConnection();

  let stream;
  let closeStream;

  try {
    const result = await runPreparedStatementStream(
      conn,
      service,
      fda.fdaId,
      daId,
      params,
      servicePath,
    );

    stream = result.stream;
    closeStream = result.close;
  } catch (err) {
    await releaseDBConnection(conn);
    throw err;
  }

  let cleaned = false;
  const cleanup = async () => {
    if (cleaned) {
      return;
    }
    cleaned = true;

    try {
      await closeStream();
    } finally {
      await releaseDBConnection(conn);
    }
  };

  req.on('close', () => {
    cleanup().catch(() => {});
  });

  return {
    columnNames: stream.columnNames(),
    async readNextRows() {
      const chunk = await stream.fetchChunk();
      return chunk.rowCount > 0 ? chunk.getRows() : [];
    },
    close: cleanup,
  };
}

async function createFreshRowSource({
  fda,
  service,
  servicePath,
  fdaId,
  daId,
  params,
  req,
  sqlDump = false,
}) {
  assertFreshQueriesEnabled(config.roles.syncQueries);

  const releaseFreshSlot = acquireFreshQuerySlot(
    config.freshQueries.maxConcurrent,
  );
  let cursorReader;

  try {
    const { datasource, text, values } = await buildFreshQueryStatement({
      fda,
      service,
      servicePath,
      fdaId,
      daId,
      params,
    });

    if (sqlDump && datasource.type === 'mongodb') {
      throw unsupportedSqlOutputError();
    }

    await claimFDADownload(fda);
    try {
      cursorReader =
        datasource.type === 'mongodb'
          ? await createMongoCursorReader(datasource.config, fda.query)
          : await createPgCursorReader(
              datasource.config,
              text,
              values,
              FRESH_CURSOR_BATCH_SIZE,
              { sqlDump },
            );
    } catch (e) {
      await releaseFDADownload(fda);
      throw e;
    }

    req.on('close', () => {
      cursorReader?.close().catch(() => {});
    });

    return {
      columnNames: null,
      columns: cursorReader.columns,
      readNextRows: () => cursorReader.readNextChunk(),
      close: async () => {
        await cursorReader?.close();
        releaseFreshSlot();
      },
    };
  } catch (e) {
    releaseFreshSlot();
    throw e;
  }
}

async function executeFreshQuery({
  fda,
  service,
  servicePath,
  fdaId,
  daId,
  params,
}) {
  assertFreshQueriesEnabled(config.roles.syncQueries);

  const releaseFreshSlot = acquireFreshQuerySlot(
    config.freshQueries.maxConcurrent,
  );
  try {
    const { datasource, text, values } = await buildFreshQueryStatement({
      fda,
      service,
      servicePath,
      fdaId,
      daId,
      params,
    });

    await claimFDADownload(fda);
    let rows;
    try {
      rows =
        datasource.type === 'mongodb'
          ? await runMongoQuery(datasource.config, fda.query)
          : await runPgQuery(datasource.config, text, values);
    } catch (e) {
      await releaseFDADownload(fda);
      throw e;
    }
    return normalizeForSerialization(rows);
  } finally {
    releaseFreshSlot();
  }
}

async function buildFreshQueryStatement({
  fda,
  service,
  servicePath,
  fdaId,
  daId,
  params,
}) {
  const datasource = await resolveDatasource(
    service,
    fda.datasourceId ?? DEFAULT_DATASOURCE_ID,
  );

  if (daId === DEFAULT_DATA_ACCESS_ID) {
    const text =
      datasource.type === 'mongodb' ? null : buildFreshQueryFromFDA(fda);
    return { datasource, text, values: [] };
  }

  const da = await retrieveDA(service, fdaId, daId, servicePath);
  if (!da?.query) {
    throw new FDAError(
      404,
      'DaNotFound',
      `DA ${daId} does not exist in FDA ${fdaId} with service ${service}.`,
    );
  }
  assertFreshDAsSupported(fdaId, datasource);

  const validatedParams = resolveDAParams(
    params || {},
    da.params,
    da.timeRange,
  );
  const freshBaseQuery = buildFreshDAQuery(fda.query, da.query);

  return {
    datasource,
    ...replaceNamedParamsWithPositional(freshBaseQuery, validatedParams),
  };
}

function assertFreshDAsSupported(fdaId, datasource) {
  if (datasource.type === 'mongodb') {
    throw new FDAError(
      409,
      'FDAOnlyFresh',
      `FDA ${fdaId} is an only-fresh MongoDB FDA and only supports the fixed ${DEFAULT_DATA_ACCESS_ID}.`,
    );
  }
}

function assertFixedDANotModified(fda, daId) {
  if (fda?.cached === false && daId === DEFAULT_DATA_ACCESS_ID) {
    throw new FDAError(
      409,
      'FDAOnlyFresh',
      `${DEFAULT_DATA_ACCESS_ID} of an only-fresh FDA is fixed and cannot be created, modified or deleted.`,
    );
  }
}

async function validateDAQueryForFDA(
  conn,
  { fda, service, fdaId, userQuery, servicePath },
) {
  if (fda?.cached === false) {
    const datasource = await resolveDatasource(
      service,
      fda.datasourceId ?? DEFAULT_DATASOURCE_ID,
    );
    assertFreshDAsSupported(fdaId, datasource);
    buildFreshDAQuery(fda.query, userQuery);
    return;
  }

  if (shouldValidateDACompatibility(fda)) {
    await validateDAQuery(conn, service, fdaId, userQuery, servicePath);
  }
}

function buildFreshQueryFromFDA(fda) {
  return removeTrailingSemicolon(fda.query?.trim() || '');
}

function buildFreshDAQuery(fdaQuery, daQuery) {
  const cleanFdaQuery = removeTrailingSemicolon(fdaQuery?.trim() || '');
  const cleanDaQuery = removeTrailingSemicolon(daQuery?.trim() || '');

  if (!cleanDaQuery || /^from\b/i.test(cleanDaQuery)) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      'DA query must not include FROM clause at start. It is managed internally.',
    );
  }

  if (!/^select\b/i.test(cleanDaQuery)) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      'Fresh query mode requires DA query to start with SELECT.',
    );
  }

  const selectTail = cleanDaQuery.replace(/^select\s+/i, '');
  const clauseMatch = selectTail.match(
    /\b(where|group\s+by|having|order\s+by|limit|offset)\b/i,
  );

  const projection = clauseMatch
    ? selectTail.slice(0, clauseMatch.index).trim()
    : selectTail.trim();
  const clauses = clauseMatch ? selectTail.slice(clauseMatch.index).trim() : '';

  if (!projection) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      'DA query must contain a SELECT projection.',
    );
  }

  if (/\bfrom\b/i.test(projection)) {
    throw new FDAError(
      400,
      'InvalidDAQuery',
      'DA query must not include FROM clause. It is managed internally.',
    );
  }

  const trailing = clauses ? ` ${clauses}` : '';
  return `SELECT ${projection} FROM (${cleanFdaQuery}) AS fda_source${trailing}`;
}

function replaceNamedParamsWithPositional(query, params) {
  const indexes = new Map();
  const values = [];

  const text = query.replaceAll(/\$([A-Za-z_]\w*)/g, (_m, name) => {
    if (!Object.hasOwn(params, name)) {
      /* c8 ignore next 5 */
      throw new FDAError(
        400,
        'InvalidQueryParam',
        `Missing required param "${name}".`,
      );
    }

    if (!indexes.has(name)) {
      indexes.set(name, values.length + 1);
      values.push(params[name]);
    }

    return `$${indexes.get(name)}`;
  });

  return { text, values };
}

function removeTrailingSemicolon(query) {
  return query.replace(/;+\s*$/, '');
}

export async function createDA(
  service,
  fdaId,
  daId,
  description,
  userQuery,
  params,
  visibility,
  servicePath,
  timeRange,
) {
  const conn = await getDBConnection();

  try {
    let fda;
    if (visibility !== undefined || servicePath !== undefined) {
      fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
    }

    if (!fda) {
      fda = await retrieveFDA(service, fdaId, servicePath);
    }

    assertFixedDANotModified(fda, daId);
    const existing = await retrieveDA(service, fdaId, daId, servicePath);

    if (existing) {
      throw new FDAError(
        409,
        'DuplicatedKey',
        `DA ${daId} already exists in FDA ${fdaId}`,
      );
    }

    const normalizedParams = checkParams(params);
    const normalizedTimeRange = checkTimeRange(timeRange, normalizedParams);
    validateDAParamBindings(userQuery, normalizedParams || []);
    await validateDAQueryForFDA(conn, {
      fda,
      service,
      fdaId,
      userQuery,
      servicePath,
    });
    await storeDA(
      service,
      fdaId,
      servicePath,
      daId,
      description,
      userQuery,
      normalizedParams,
      normalizedTimeRange,
    );
  } finally {
    await releaseDBConnection(conn);
  }
}

export async function fetchFDA({
  fdaId,
  query,
  service,
  visibility,
  servicePath,
  description,
  refreshPolicy,
  timeColumn,
  objStgConf,
  defaultDataAccessEnabled,
  cached = true,
  datasourceId = DEFAULT_DATASOURCE_ID,
  validationMode = FDA_VALIDATION_MODE_STRICT,
  downloadOptions = {},
  lazy,
}) {
  const downloadPolicy = normalizeDownloadPolicy(downloadOptions);
  const normalizedVisibility = normalizeVisibility(visibility);
  const normalizedServicePath = normalizeServicePath(servicePath);
  const datasource = await getDatasourceForService(service, datasourceId);
  validateScheduledOptions(refreshPolicy, objStgConf, timeColumn);
  const lazyEnabled = resolveLazy(lazy, refreshPolicy, cached);

  if (datasource.type === 'mongodb') {
    validateMongoFDAContract(query, timeColumn, refreshPolicy);
  }

  const sourceSchema = await validateAndGetSourceSchema(
    datasource,
    validationMode,
    query,
    timeColumn,
    cached,
  );

  const persistedSchema = buildPersistedSchema(sourceSchema);

  await createFDAMongo({
    fdaId,
    query,
    service,
    visibility: normalizedVisibility,
    servicePath: normalizedServicePath,
    description,
    refreshPolicy,
    timeColumn,
    objStgConf,
    cached,
    datasourceId,
    validationMode,
    schema: persistedSchema,
    downloadPolicy,
    lazy: lazyEnabled,
  });

  if (cached && validationMode === FDA_VALIDATION_MODE_STRICT) {
    await prepareCachedFDA({
      service,
      fdaId,
      query,
      servicePath: normalizedServicePath,
      datasourceId,
      timeColumn,
      objStgConf,
      defaultDataAccessEnabled,
      visibility: normalizedVisibility,
      sourceSchema,
    });
  }

  if (!cached) {
    await storeFixedDA({
      service,
      fdaId,
      servicePath: normalizedServicePath,
    });
    return { status: 'pending' };
  }

  if (lazyEnabled) {
    return { status: 'idle' };
  }

  // Schedule refreshes according to the refresh policy
  await scheduleFDAJobs({
    fdaId,
    query,
    service,
    servicePath: normalizedServicePath,
    timeColumn,
    refreshPolicy,
    objStgConf,
    datasource,
  });

  return { status: 'pending' };
}

async function storeFixedDA({ service, fdaId, servicePath }) {
  try {
    await storeDA(
      service,
      fdaId,
      servicePath,
      DEFAULT_DATA_ACCESS_ID,
      'Fixed Data Access returning the whole FDA query result. Always fresh.',
      'SELECT *',
      [],
    );
  } catch (err) {
    await rollbackFDAProvisioning(service, fdaId, servicePath);
    throw err;
  }
}

function resolveLazy(lazy, refreshPolicy, cached) {
  const onDemand = refreshPolicy?.type === 'onDemand';

  if ((lazy || onDemand) && cached === false) {
    throw new FDAError(
      400,
      'InvalidParam',
      'lazy and onDemand refresh policy are only supported for cached FDAs.',
    );
  }

  if (onDemand && lazy === false) {
    throw new FDAError(
      400,
      'InvalidParam',
      'onDemand refresh policy is always lazy; lazy cannot be false.',
    );
  }

  return onDemand || lazy === true;
}

async function validateAndGetSourceSchema(
  datasource,
  validationMode,
  query,
  timeColumn,
  cached,
) {
  if (validationMode !== FDA_VALIDATION_MODE_STRICT) {
    return null;
  }

  if (datasource.type === 'postgres') {
    return validatePostgresQuery(datasource.config, query, {
      timeColumn,
      returnColumns: true,
    });
  }

  if (cached === false) {
    await validateMongoQuery(datasource.config, query);
    return null;
  }

  return resolveMongoSourceSchema(datasource.config, query);
}

async function resolveMongoSourceSchema(dsConfig, query) {
  const columns = getMongoDeclaredColumns(query);

  if (columns.length === 0) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Cached Mongo FDAs in strict mode must declare their output columns: use a ' +
        'projection with the fields to include (find queries) or end the pipeline ' +
        'with a $project/$group stage (aggregation queries). Use validationMode ' +
        '"unchecked" to derive the columns from a sample document instead.',
    );
  }

  await validateMongoQuery(dsConfig, query);

  return {
    columns,
    fields: columns.map((name) => ({ name, duckdbType: UNKNOWN_COLUMN_TYPE })),
    columnTypesKnown: false,
  };
}

async function prepareCachedFDA({
  service,
  fdaId,
  query,
  servicePath,
  datasourceId,
  timeColumn,
  objStgConf,
  defaultDataAccessEnabled,
  visibility,
  sourceSchema,
}) {
  try {
    await createParquet(
      service,
      fdaId,
      query,
      servicePath,
      datasourceId,
      timeColumn,
      objStgConf,
      sourceSchema,
    );
  } catch (err) {
    await rollbackFDAProvisioning(service, fdaId, servicePath);
    throw err;
  }

  await createDefaultDAIfNeeded({
    cached: true,
    defaultDataAccessEnabled,
    service,
    fdaId,
    normalizedServicePath: servicePath,
    timeColumn,
    objStgConf,
    normalizedVisibility: visibility,
    sourceSchema,
  });
}

function resolveRefreshQueries(
  datasource,
  refreshPolicy,
  query,
  timeColumn,
  objStgConf,
) {
  const windowQueryFn =
    datasource.type === 'mongodb' ? getMongoWindowQuery : getWindowQuery;

  if (refreshPolicy?.type === 'onDemand') {
    const firstQuery = windowQueryFn(
      query,
      timeColumn,
      refreshPolicy.params?.windowSize,
    );
    return { firstQuery, recurringQuery: firstQuery };
  }

  if (refreshPolicy?.type !== 'window') {
    return {
      firstQuery: query,
      recurringQuery: query,
    };
  }

  return {
    firstQuery: windowQueryFn(
      query,
      timeColumn,
      refreshPolicy.params.windowSize,
    ),
    recurringQuery: windowQueryFn(
      query,
      timeColumn,
      refreshPolicy.params.fetchSize,
      objStgConf?.partition,
    ),
  };
}

function getWindowQuery(query, timeColumn, size, partition) {
  if (!size) {
    return query;
  }
  return getUpdateWindowQuery(
    query,
    timeColumn,
    getWindowStartDate(size, partition),
  );
}

function getMongoWindowQuery(query, timeColumn, size, partition) {
  if (!size) {
    return query;
  }
  return getUpdateMongoWindowQuery(
    query,
    timeColumn,
    getWindowStartDate(size, partition),
  );
}

function getWindowStartDate(size, partition) {
  const start = getPreviousWindowStartDate(size);
  if (!partition || partition === 'none') {
    return start;
  }
  return getPartitionStart(new Date(start), partition).toISOString();
}

function validateOnDemandOptions(refreshPolicy, objStgConf, timeColumn) {
  const { maxAge, windowSize, ...unsupported } = refreshPolicy.params || {};

  if (!maxAge) {
    throw new FDAError(
      400,
      'InvalidParam',
      'Missing required refresh policy parameter: maxAge.',
    );
  }

  if (convertRefreshIntervalToMs(maxAge) === null) {
    throw new FDAError(400, 'InvalidParam', `Invalid maxAge "${maxAge}".`);
  }

  const unsupportedParams = Object.keys(unsupported);
  if (unsupportedParams.length > 0) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Unsupported onDemand refresh policy parameters: ${unsupportedParams.join(', ')}.`,
    );
  }

  if (objStgConf?.partition && !timeColumn) {
    throw new FDAError(
      400,
      'InvalidParam',
      'timeColumn is required when using partitioning.',
    );
  }

  validatePartitionType(objStgConf);
  validateWindowSizeRequiresPartition(windowSize, objStgConf);
  validateWindowSize(windowSize);
}

function validateScheduledOptions(refreshPolicy, objStgConf, timeColumn) {
  if (!refreshPolicy) {
    return;
  }

  if (!VALID_REFRESH_POLICY_TYPES.includes(refreshPolicy.type)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid refresh policy type "${refreshPolicy.type}".`,
    );
  }

  if (refreshPolicy.type === 'none') {
    return;
  }

  if (refreshPolicy.type === 'onDemand') {
    validateOnDemandOptions(refreshPolicy, objStgConf, timeColumn);
    return;
  }

  if (
    (refreshPolicy.type === 'window' || objStgConf?.partition) &&
    !timeColumn
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      'timeColumn is required when using window refresh policy or partitioning.',
    );
  }

  const { refreshInterval, fetchSize, windowSize } = refreshPolicy.params || {};
  validateRefreshInterval(refreshInterval);

  if (refreshPolicy.type === 'window') {
    validateFetchSize(fetchSize);
    validateWindowSizeRequiresPartition(windowSize, objStgConf);
  }

  validateWindowSize(windowSize);
  validateFetchSizeWithinWindowSize(fetchSize, windowSize);
  validatePartitionType(objStgConf);
  validateConsistencyRefreshInterval(refreshPolicy);
  validatePartitionAlignment(refreshInterval, fetchSize, objStgConf);
}

function validateRefreshInterval(refreshInterval) {
  if (!refreshInterval) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Missing required refresh policy parameter: refreshInterval.`,
    );
  }

  if (convertRefreshIntervalToMs(refreshInterval) === null) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid refresh interval "${refreshInterval}".`,
    );
  }
}

function validateFetchSize(fetchSize) {
  if (!fetchSize) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Missing required refresh policy parameter: fetchSize.`,
    );
  }

  const { unit } = processFetchSize(fetchSize);
  if (!VALID_WINDOW_FETCH_SIZES.includes(unit)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid fetchSize "${fetchSize}".`,
    );
  }
}

function validateWindowSizeRequiresPartition(windowSize, objStgConf) {
  if (windowSize && !objStgConf?.partition) {
    throw new FDAError(
      400,
      'InvalidParam',
      'windowSize requires objStgConf.partition.',
    );
  }
}

function validateFetchSizeWithinWindowSize(fetchSize, windowSize) {
  if (!fetchSize || !windowSize) {
    return;
  }

  if (getNominalSizeMs(fetchSize) > getNominalSizeMs(windowSize)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `fetchSize "${fetchSize}" must not be greater than windowSize "${windowSize}".`,
    );
  }
}

function getNominalSizeMs(size) {
  const { amount, unit } = processFetchSize(size);
  return amount * DURATION_UNITS_MS[unit];
}

function validateWindowSize(windowSize) {
  if (windowSize && !getWindowDate(processFetchSize(windowSize).unit)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid windowSize "${windowSize}".`,
    );
  }
}

function validatePartitionType(objStgConf) {
  if (
    objStgConf?.partition &&
    !PARTITION_TYPES.includes(objStgConf.partition)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid partition type "${objStgConf.partition}".`,
    );
  }
}

function validateConsistencyRefreshInterval(refreshPolicy) {
  const { refreshInterval, consistencyRefreshInterval } =
    refreshPolicy.params || {};

  if (!consistencyRefreshInterval) {
    return;
  }

  if (refreshPolicy.type !== 'window') {
    throw new FDAError(
      400,
      'InvalidParam',
      'consistencyRefreshInterval is only supported for window refresh policy.',
    );
  }

  const consistencyMs = convertRefreshIntervalToMs(consistencyRefreshInterval);
  if (consistencyMs === null) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid consistency refresh interval "${consistencyRefreshInterval}".`,
    );
  }

  const refreshMs = convertRefreshIntervalToMs(refreshInterval);
  if (refreshMs !== null && consistencyMs < refreshMs) {
    throw new FDAError(
      400,
      'InvalidParam',
      `consistencyRefreshInterval ("${consistencyRefreshInterval}") must be greater than refreshInterval ("${refreshInterval}").`,
    );
  }
}

function validatePartitionAlignment(refreshInterval, fetchSize, objStgConf) {
  // RefreshInterval must be smaller or equal than partition size
  if (!refreshIntervalPartitionCheck(refreshInterval, objStgConf?.partition)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Refresh interval "${refreshInterval}" must be smaller or equal than partition size "${objStgConf?.partition}".`,
    );
  }

  const partition = objStgConf?.partition;
  if (
    partition &&
    (!fetchSize || processFetchSize(fetchSize).unit !== partition)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Fetch size "${fetchSize}" must use the partition unit "${partition}" (e.g. "${partition}" or "3 ${partition}s").`,
    );
  }
}

function validateUploadOptions(timeColumn, objStgConf) {
  if (
    objStgConf === null ||
    typeof objStgConf !== 'object' ||
    Array.isArray(objStgConf)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      'objStgConf must be a JSON object.',
    );
  }

  assertValidTimeColumnName(timeColumn);

  if (objStgConf.partition) {
    if (!PARTITION_TYPES.includes(objStgConf.partition)) {
      throw new FDAError(
        400,
        'InvalidParam',
        `Invalid partition type "${objStgConf.partition}".`,
      );
    }

    if (!timeColumn) {
      throw new FDAError(
        400,
        'InvalidParam',
        'timeColumn is required when using objStgConf.partition.',
      );
    }
  }

  if (objStgConf.compression !== undefined && objStgConf.compression !== null) {
    if (
      objStgConf.compression !== true &&
      objStgConf.compression !== false &&
      objStgConf.compression !== 'zstd'
    ) {
      throw new FDAError(
        400,
        'InvalidParam',
        `Invalid compression type "${objStgConf.compression}".`,
      );
    }
  }
}

export async function putFDA(
  service,
  fdaId,
  visibility,
  servicePath,
  updates = {},
) {
  const normalizedServicePath = normalizeServicePath(servicePath);
  const fda =
    visibility === undefined
      ? await getStoredFDA(service, fdaId, normalizedServicePath)
      : await getAccessibleFDA(service, fdaId, visibility, servicePath);

  assertFDAIsCached(fda, fdaId);

  // Upload FDAs have no source query, so they have no datasource to refetch from
  const uploadFDA = isUploadFDA(fda);
  if (uploadFDA && Object.keys(updates).length === 0) {
    throw new FDAError(
      409,
      'FDAUploadNotRegenerable',
      `FDA ${fdaId} was created from an uploaded file and cannot be regenerated.`,
    );
  }

  const datasource = uploadFDA
    ? null
    : await resolveDatasource(
        service,
        fda.datasourceId ?? DEFAULT_DATASOURCE_ID,
      );

  if (Object.keys(updates).length === 0) {
    return regenerateFDAWithoutUpdates(
      service,
      fdaId,
      normalizedServicePath,
      fda,
      datasource,
    );
  }

  const validated = await validateFDAUpdate(fda, datasource, updates);
  const { setFields, unsetFields } = validated;

  // Upload FDAs have no source to refetch from, so the new values are only stored
  if (uploadFDA) {
    const updated = await updateFDAFields(
      service,
      fdaId,
      normalizedServicePath,
      setFields,
      unsetFields,
    );
    return { regenerated: false, status: updated.status };
  }

  // A lazy FDA never fetched has no data yet, so it only needs its first fetch
  if (isMaterializedOnDemand(fda) && !fda.lastFetch) {
    return updateIdleLazyFDA(service, fdaId, normalizedServicePath, validated);
  }

  // Claims the FDA (409 if it is being processed) and stores the new values atomically
  const previous = await regenerateFDA(
    service,
    fdaId,
    normalizedServicePath,
    setFields,
    unsetFields,
  );

  await refreshFDAJobsAndStorage({
    service,
    fdaId,
    servicePath: previous.servicePath ?? normalizedServicePath,
    previous,
    datasource,
    rescheduleJobs: validated.rescheduleJobs,
    rebuildStorage: validated.rebuildStorage,
  });

  await scheduleFDARegeneration(
    service,
    fdaId,
    normalizedServicePath,
    previous,
    datasource,
  );
  return { regenerated: true };
}

async function regenerateFDAWithoutUpdates(
  service,
  fdaId,
  normalizedServicePath,
  fda,
  datasource,
) {
  await resolveSourceSchema(datasource, fda);

  if (isMaterializedOnDemand(fda) && !fda.lastFetch) {
    await materializeIdleFDA(fda);
    return { regenerated: true };
  }

  const previous = await regenerateFDA(service, fdaId, normalizedServicePath);
  await scheduleFDARegeneration(
    service,
    fdaId,
    normalizedServicePath,
    previous,
    datasource,
  );
  return { regenerated: true };
}

async function updateIdleLazyFDA(
  service,
  fdaId,
  normalizedServicePath,
  { setFields, unsetFields, rescheduleJobs, rebuildStorage },
) {
  await updateFDAFields(
    service,
    fdaId,
    normalizedServicePath,
    setFields,
    unsetFields,
  );
  if (rescheduleJobs) {
    await cancelFDARecurringJobs(service, fdaId, normalizedServicePath);
  }
  if (rebuildStorage) {
    await dropFDAStorage(service, fdaId, normalizedServicePath);
  }
  // If a query claimed it after the update, its fetch already uses the new values
  await requestOnDemandRefresh(
    { service, fdaId, servicePath: normalizedServicePath },
    { ignoreRetryBackoff: true },
  );
  return { regenerated: true };
}

async function refreshFDAJobsAndStorage({
  service,
  fdaId,
  servicePath,
  previous,
  datasource,
  rescheduleJobs,
  rebuildStorage,
}) {
  try {
    // Cancel the old jobs first, so none writes with the old layout while the storage is dropped
    if (rescheduleJobs || rebuildStorage) {
      await cancelFDARecurringJobs(service, fdaId, servicePath);
    }

    if (rebuildStorage) {
      await dropFDAStorage(service, fdaId, servicePath);
    }

    if (rescheduleJobs) {
      await scheduleRecurringFDAJobs({
        fdaId,
        query: previous.query,
        service,
        servicePath,
        timeColumn: previous.timeColumn,
        refreshPolicy: previous.refreshPolicy,
        objStgConf: previous.objStgConf,
        datasource,
      });
    }
  } catch (err) {
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'failed',
      progress: 0,
      error: err.message,
    });
    throw err;
  }
}

function isUploadFDA(fda) {
  return fda.query === null || fda.query === undefined;
}

async function scheduleFDARegeneration(
  service,
  fdaId,
  normalizedServicePath,
  previous,
  datasource,
) {
  const agenda = getAgenda();

  // Execute refresh immediately (when a fetcher is free)
  const effectiveServicePath = previous.servicePath ?? normalizedServicePath;

  const { firstQuery } = resolveRefreshQueries(
    datasource,
    previous.refreshPolicy,
    previous.query,
    previous.timeColumn,
  );
  await agenda.now('refresh-fda', {
    fdaId,
    query: firstQuery,
    service,
    servicePath: effectiveServicePath,
    timeColumn: previous.timeColumn,
    refreshPolicy: previous.refreshPolicy,
    objStgConf: previous.objStgConf,
    datasourceId: previous.datasourceId ?? DEFAULT_DATASOURCE_ID,
  });

  if (previous.refreshPolicy?.params?.windowSize) {
    await agenda.now('clean-partition', {
      fdaId,
      service,
      servicePath: effectiveServicePath,
      windowSize: previous.refreshPolicy.params.windowSize,
      objStgConf: previous.objStgConf,
    });
  }
}

async function validateFDAUpdate(fda, datasource, updates) {
  let validated;
  try {
    validated = validateUpdateBody(fda, updates);
  } catch (err) {
    throw toInvalidUpdateBodyError(err);
  }

  if (!isUploadFDA(fda)) {
    try {
      await validateSourceForUpdate(fda, datasource, validated.effective);
    } catch (err) {
      // Only the body values the source validation depends on make it an
      // invalid body; otherwise it fails as it would without a body
      const bodyAffectsSource =
        updates.timeColumn !== undefined ||
        updates.validationMode !== undefined;
      throw bodyAffectsSource ? toInvalidUpdateBodyError(err) : err;
    }
  }

  const { setFields, unsetFields, rescheduleJobs, rebuildStorage } = validated;
  return { setFields, unsetFields, rescheduleJobs, rebuildStorage };
}

function validateUpdateBody(fda, updates) {
  validateUpdateFieldTypes(updates);
  const effective = getEffectiveUpdateValues(fda, updates);
  validateEffectiveUpdateValues(effective);
  const { rescheduleJobs, rebuildStorage } = getUpdateImpact(fda, effective);
  if (isUploadFDA(fda)) {
    validateUploadFDAUpdate(updates, effective, rebuildStorage);
  }
  const { setFields, unsetFields } = buildUpdateFields(
    fda,
    updates,
    effective,
    rebuildStorage,
  );

  return { effective, setFields, unsetFields, rescheduleJobs, rebuildStorage };
}

function toInvalidUpdateBodyError(err) {
  if (err.status !== 400) {
    return err;
  }
  return new FDAError(
    400,
    'InvalidUpdateBody',
    `Error updating FDA with new values: ${err.message}`,
  );
}

function validateUpdateFieldTypes({ description, refreshPolicy, objStgConf }) {
  if (description !== undefined && typeof description !== 'string') {
    throw new FDAError(400, 'InvalidParam', 'description must be a string.');
  }

  if (refreshPolicy !== undefined && !isPlainObject(refreshPolicy)) {
    throw new FDAError(
      400,
      'InvalidParam',
      'refreshPolicy must be a JSON object.',
    );
  }

  if (objStgConf !== undefined) {
    validateObjStgConfUpdate(objStgConf);
  }
}

// The values the FDA will have after the update: the sent ones or the stored ones
function getEffectiveUpdateValues(fda, updates) {
  const { timeColumn, validationMode, refreshPolicy, objStgConf } = updates;

  const effectiveValidationMode =
    validationMode === undefined ? fda.validationMode : validationMode;
  // objStgConf is merged, so sending only compression keeps the partition
  const effectiveObjStgConf = { ...fda.objStgConf, ...objStgConf };
  if (effectiveObjStgConf.partition === 'none') {
    delete effectiveObjStgConf.partition;
  }

  return {
    timeColumn: timeColumn === undefined ? fda.timeColumn : timeColumn,
    validationMode: effectiveValidationMode ?? FDA_VALIDATION_MODE_STRICT,
    refreshPolicy:
      refreshPolicy === undefined
        ? fda.refreshPolicy ?? { type: 'none' }
        : refreshPolicy,
    objStgConf: effectiveObjStgConf,
  };
}

function validateEffectiveUpdateValues({
  timeColumn,
  validationMode,
  refreshPolicy,
  objStgConf,
}) {
  assertValidTimeColumnName(timeColumn);

  if (!VALIDATION_MODES.includes(validationMode)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid validation mode "${validationMode}".`,
    );
  }

  if (objStgConf.partition && !timeColumn) {
    throw new FDAError(
      400,
      'InvalidParam',
      'timeColumn is required when using partitioning.',
    );
  }

  validateScheduledOptions(refreshPolicy, objStgConf, timeColumn);
}

function getUpdateImpact(fda, effective) {
  const timeColumnChanged =
    (effective.timeColumn ?? null) !== (fda.timeColumn ?? null);
  const partitionChanged =
    (effective.objStgConf.partition ?? null) !==
    (getEffectivePartition(fda.objStgConf) ?? null);

  return {
    // Recurring jobs keep a copy of these values, so they must be recreated
    rescheduleJobs:
      timeColumnChanged ||
      !isDeepStrictEqual(effective.refreshPolicy, fda.refreshPolicy) ||
      !isDeepStrictEqual(effective.objStgConf, fda.objStgConf ?? {}),
    // Partition folders depend on the partition type and the timeColumn, so
    // changing them requires rebuilding the stored files from scratch
    rebuildStorage:
      partitionChanged ||
      (Boolean(effective.objStgConf.partition) && timeColumnChanged),
  };
}

// Upload FDAs have no source query to refetch from, and their files are never rewritten
function validateUploadFDAUpdate(updates, effective, rebuildStorage) {
  if (effective.refreshPolicy.type !== 'none') {
    throw new FDAError(
      400,
      'InvalidParam',
      'Upload FDAs cannot have a refreshPolicy; omit it or set {"type":"none"}',
    );
  }
  if (updates.objStgConf !== undefined || rebuildStorage) {
    throw new FDAError(
      400,
      'InvalidParam',
      'Upload FDAs cannot change their objStgConf or partitioned timeColumn.',
    );
  }
}

async function validateSourceForUpdate(fda, datasource, effective) {
  if (datasource.type === 'mongodb') {
    validateMongoFDAContract(fda.query, effective.timeColumn);
  }

  await validateAndGetSourceSchema(
    datasource,
    effective.validationMode,
    fda.query,
    effective.timeColumn,
    fda.cached ?? true,
  );
}

function buildUpdateFields(fda, updates, effective, rebuildStorage) {
  const setFields = {};
  const unsetFields = [];

  for (const field of ['description', 'timeColumn']) {
    if (updates[field] !== undefined) {
      setFields[field] = updates[field];
    }
  }
  for (const field of ['validationMode', 'refreshPolicy', 'objStgConf']) {
    if (updates[field] !== undefined) {
      setFields[field] = effective[field];
    }
  }
  // onDemand FDAs are always lazy, as on creation
  if (updates.refreshPolicy?.type === 'onDemand') {
    setFields.lazy = true;
  }

  const { maxDownloads, expirationDate, validityPeriod } = updates;
  if (
    maxDownloads !== undefined ||
    expirationDate !== undefined ||
    validityPeriod !== undefined
  ) {
    const downloadPolicy = buildUpdatedDownloadPolicy(
      fda.downloadPolicy,
      updates,
    );
    if (downloadPolicy) {
      setFields.downloadPolicy = downloadPolicy;
    } else {
      unsetFields.push('downloadPolicy');
    }
  }

  if (rebuildStorage) {
    unsetFields.push('lastFetch', 'lastFetchStartedAt');
  }

  return { setFields, unsetFields };
}

function assertValidTimeColumnName(timeColumn) {
  if (timeColumn === undefined || timeColumn === null) {
    return;
  }
  if (
    typeof timeColumn !== 'string' ||
    timeColumn.length === 0 ||
    !TIME_COLUMN_NAME_PATTERN.test(timeColumn)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid time column name "${timeColumn}".`,
    );
  }
}

function validateObjStgConfUpdate(objStgConf) {
  if (!isPlainObject(objStgConf)) {
    throw new FDAError(
      400,
      'InvalidParam',
      'objStgConf must be a JSON object.',
    );
  }

  const unknownKeys = Object.keys(objStgConf).filter(
    (key) => !['partition', 'compression'].includes(key),
  );
  if (unknownKeys.length > 0) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Unknown objStgConf fields: ${unknownKeys.join(', ')}.`,
    );
  }

  if (
    objStgConf.partition !== undefined &&
    !PARTITION_TYPES.includes(objStgConf.partition)
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid partition type "${objStgConf.partition}".`,
    );
  }

  if (
    objStgConf.compression !== undefined &&
    typeof objStgConf.compression !== 'boolean'
  ) {
    throw new FDAError(
      400,
      'InvalidParam',
      'objStgConf.compression must be a boolean.',
    );
  }
}

// Each download limit is updated independently: null removes it, and a
// validityPeriod starts counting from the update. downloadsUsed is kept.
function buildUpdatedDownloadPolicy(
  currentPolicy,
  { maxDownloads, expirationDate, validityPeriod },
) {
  const updatedLimits = normalizeDownloadPolicy({
    maxDownloads: maxDownloads ?? undefined,
    expirationDate: expirationDate ?? undefined,
    validityPeriod: validityPeriod ?? undefined,
  });

  const downloadPolicy = { ...currentPolicy };
  if (maxDownloads === null) {
    delete downloadPolicy.maxDownloads;
  }
  if (expirationDate === null || validityPeriod === null) {
    delete downloadPolicy.expirationDate;
  }
  Object.assign(downloadPolicy, updatedLimits);

  return Object.keys(downloadPolicy).length > 0 ? downloadPolicy : undefined;
}

function getEffectivePartition(objStgConf) {
  const partition = objStgConf?.partition;
  return partition && partition !== 'none' ? partition : undefined;
}

function isPlainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

async function materializeIdleFDA(fda) {
  if (await requestOnDemandRefresh(fda, { ignoreRetryBackoff: true })) {
    return;
  }

  throw new FDAError(
    409,
    'AlreadyFetching',
    `FDA ${fda.fdaId} is already being materialized`,
  );
}

async function resolveSourceSchema(datasource, fda) {
  if (datasource.type !== 'postgres') {
    return null;
  }

  const sourceSchema = await validateAndGetSourceSchema(
    datasource,
    fda.validationMode ?? FDA_VALIDATION_MODE_STRICT,
    fda.query,
    fda.timeColumn,
    true,
  );

  return buildPersistedSchema(sourceSchema);
}

async function canonicalizeSchemaTypes(schemaFields) {
  const conn = await getDBConnection();
  try {
    const selectList = schemaFields
      .map(({ type }, index) => `CAST(NULL AS ${type}) AS c${index}`)
      .join(', ');
    const describeResult = await conn.run(`DESCRIBE SELECT ${selectList}`);
    const describeRows = await Promise.resolve(
      describeResult.getRowObjectsJson(),
    );

    return schemaFields.map(({ name }, index) => ({
      name,
      type: describeRows[index].column_type,
    }));
  } finally {
    await releaseDBConnection(conn);
  }
}

function diffSchemas(previousSchema, currentSchema) {
  const previousTypes = new Map(
    previousSchema.map(({ name, type }) => [name, type]),
  );
  const currentNames = new Set(currentSchema.map(({ name }) => name));
  const keptInPreviousOrder = previousSchema
    .map(({ name }) => name)
    .filter((name) => currentNames.has(name));
  const keptInCurrentOrder = currentSchema
    .map(({ name }) => name)
    .filter((name) => previousTypes.has(name));

  return {
    added: currentSchema
      .filter(({ name }) => !previousTypes.has(name))
      .map(({ name }) => name),
    removed: previousSchema
      .filter(({ name }) => !currentNames.has(name))
      .map(({ name }) => name),
    retyped: currentSchema
      .filter(
        ({ name, type }) =>
          previousTypes.has(name) && previousTypes.get(name) !== type,
      )
      .map(({ name }) => name),
    reordered: keptInPreviousOrder.some(
      (name, index) => name !== keptInCurrentOrder[index],
    ),
  };
}

function isSameSchema(schemaA, schemaB) {
  return (
    schemaA.length === schemaB.length &&
    schemaA.every(
      ({ name, type }, index) =>
        name === schemaB[index].name && type === schemaB[index].type,
    )
  );
}

async function detectSourceSchemaChange(
  service,
  fdaId,
  servicePath,
  datasourceId,
  storedFDA,
) {
  const fda = storedFDA ?? (await retrieveFDA(service, fdaId, servicePath));
  const storedSchemaFields = normalizePersistedSchemaFields(fda?.schema);
  if (storedSchemaFields.length === 0) {
    return null;
  }

  const datasource = await resolveDatasource(service, datasourceId);
  const sourceSchemaFields = await resolveSourceSchema(datasource, fda);
  if (!sourceSchemaFields) {
    return null;
  }

  const [storedSchema, sourceSchema] = await Promise.all([
    canonicalizeSchemaTypes(storedSchemaFields),
    canonicalizeSchemaTypes(sourceSchemaFields),
  ]);
  if (isSameSchema(storedSchema, sourceSchema)) {
    return null;
  }

  return {
    fda,
    datasource,
    schema: sourceSchema,
    diff: diffSchemas(storedSchema, sourceSchema),
  };
}

function resolveScheduledRefreshQuery(datasource, fda, scheduledRefresh) {
  const { firstQuery, recurringQuery } = resolveRefreshQueries(
    datasource,
    fda.refreshPolicy,
    fda.query,
    fda.timeColumn,
    fda.objStgConf,
  );
  return scheduledRefresh === 'recurring' ? recurringQuery : firstQuery;
}

export async function processFDAAsync(
  fdaId,
  query,
  service,
  servicePath,
  timeColumn,
  refreshPolicy,
  objStgConf,
  datasourceId = DEFAULT_DATASOURCE_ID,
  scheduledRefresh = null,
) {
  const fetchLock = { service, fdaId, servicePath, owner: randomUUID() };

  const claimed = await claimFDAForFetch(fetchLock);
  if (!claimed) {
    logger.info(
      { fdaId, service, servicePath },
      'Skipping refresh: FDA no longer exists or is being deleted',
    );
    return;
  }

  try {
    await keepAlive(
      () => renewFetchLockWhileRunning(fetchLock),
      FETCH_LOCK_LEASE_MS / 3,
      () =>
        refreshClaimedFDA(fetchLock, {
          query,
          timeColumn,
          refreshPolicy,
          objStgConf,
          datasourceId,
          scheduledRefresh,
        }),
    );
  } finally {
    await releaseFetchLockSafely(fetchLock);
  }
}

async function refreshClaimedFDA(
  fetchLock,
  {
    query,
    timeColumn,
    refreshPolicy,
    objStgConf,
    datasourceId,
    scheduledRefresh,
  },
) {
  const { service, fdaId, servicePath, owner } = fetchLock;
  const startedAt = Date.now();
  const storagePath = getFDAStoragePath(fdaId, servicePath);
  const bucketName = getBucketNameFromService(service);

  try {
    let storedFDA;
    if (scheduledRefresh) {
      storedFDA = await retrieveFDA(service, fdaId, servicePath);
      datasourceId = storedFDA.datasourceId ?? datasourceId;
      timeColumn = storedFDA.timeColumn;
      refreshPolicy = storedFDA.refreshPolicy;
      objStgConf = storedFDA.objStgConf;
      query = resolveScheduledRefreshQuery(
        await resolveDatasource(service, datasourceId),
        storedFDA,
        scheduledRefresh,
      );
    }

    const schemaChange = await detectSourceSchemaChange(
      service,
      fdaId,
      servicePath,
      datasourceId,
      storedFDA,
    );
    let refreshQuery = query;
    if (schemaChange) {
      logger.warn(
        { fdaId, ...schemaChange.diff },
        'Source schema changed, rebuilding the whole FDA',
      );
      refreshQuery = resolveRefreshQueries(
        schemaChange.datasource,
        refreshPolicy,
        schemaChange.fda.query,
        timeColumn,
      ).firstQuery;
    }

    const bytesFetched = await uploadTableToObjStg(
      service,
      datasourceId,
      refreshQuery,
      bucketName,
      storagePath,
      fdaId,
      servicePath,
      timeColumn,
      objStgConf,
      schemaChange?.schema,
      fetchLock,
    );

    await refreshFDASchemaFromStorage(service, fdaId, servicePath, objStgConf);
    await measureFDAStorageSafely(service, fdaId, servicePath);

    const completed = await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'completed',
      progress: 100,
      lastRefresh: { durationMs: Date.now() - startedAt, bytesFetched },
      fetchLockOwner: owner,
    });
    if (!completed) {
      logger.warn(
        { fdaId, service, servicePath },
        'FDA fetch lock lost after publishing; the status is left to the refresh that holds it',
      );
    }
  } catch (error) {
    if (error instanceof FDAError && error.type === 'FetchLockLost') {
      throw error;
    }
    const err = storageQuotaErrorFor(error, bucketName) ?? error;
    const failed = await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'failed',
      progress: 0,
      error: err.message,
      fetchLockOwner: owner,
    });
    if (failed) {
      await cleanFailedFetchObjects(bucketName, storagePath);
    }
    throw err;
  }
}

async function renewFetchLockWhileRunning(fetchLock) {
  const { service, fdaId, servicePath } = fetchLock;
  try {
    if (!(await renewFetchLock(fetchLock))) {
      logger.warn(
        { fdaId, service, servicePath },
        'FDA fetch lock lost while refreshing',
      );
    }
  } catch (err) {
    logger.warn(
      { err, fdaId, service, servicePath },
      'Could not renew FDA fetch lock',
    );
  }
}

async function assertFetchLockOwned(fetchLock) {
  if (!(await renewFetchLock(fetchLock))) {
    throw new FDAError(
      409,
      'FetchLockLost',
      `FDA ${fetchLock.fdaId} is now refreshed by another job; this refresh is discarded before publishing.`,
    );
  }
}

async function releaseFetchLockSafely(fetchLock) {
  const { service, fdaId, servicePath } = fetchLock;
  try {
    await releaseFetchLock(fetchLock);
  } catch (err) {
    logger.warn(
      { err, fdaId, service, servicePath },
      'Could not release FDA fetch lock; it will expire',
    );
  }
}

async function cleanFailedFetchObjects(bucketName, storagePath) {
  try {
    const s3Client = getS3Client(
      `${config.objstg.protocol}://${config.objstg.endpoint}`,
      config.objstg.usr,
      config.objstg.pass,
    );
    await dropFile(s3Client, bucketName, `${storagePath}.csv`);
    await cleanTmpFolder(s3Client, bucketName, `tmp/${storagePath}.parquet`);
  } catch (cleanupError) {
    logger.warn(
      { err: cleanupError, bucketName, storagePath },
      'Could not clean the objects left by a failed fetch',
    );
  }
}

export async function measureFDAStorage(service, fdaId, servicePath) {
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const bucketName = getBucketNameFromService(service);
  const parquetPath = `${getFDAStoragePath(fdaId, servicePath)}.parquet`;
  const listedObjects = await listObjectsWithSize(
    s3Client,
    bucketName,
    parquetPath,
  );
  const fdaObjects = listedObjects.filter(
    ({ key }) => key === parquetPath || key.startsWith(`${parquetPath}/`),
  );
  const partitionFolders = new Set(
    fdaObjects
      .filter(({ key }) => key !== parquetPath)
      .map(({ key }) => key.slice(0, key.lastIndexOf('/'))),
  );

  const storage = {
    bytes: fdaObjects.reduce((total, { size }) => total + size, 0),
    objects: fdaObjects.length,
    partitions: partitionFolders.size,
    measuredAt: new Date(),
  };

  await updateFDAStorage(service, fdaId, servicePath, storage);
  return storage;
}

async function measureFDAStorageSafely(service, fdaId, servicePath) {
  try {
    return await measureFDAStorage(service, fdaId, servicePath);
  } catch (error) {
    logger.warn(
      { err: error, fdaId, service, servicePath },
      'Could not measure FDA storage',
    );
    return null;
  }
}

async function cleanTmpFolder(s3Client, bucket, tmpPath) {
  logger.info({ bucket, tmpPath }, 'Cleaning temporary files in S3');
  // We need to clean tmp folder in failed attempts to avoid accumulation of temp files in S3
  await dropFile(s3Client, bucket, tmpPath);
  const remnantTempFiles = await listObjects(s3Client, bucket, `${tmpPath}/`);
  for (const tempPartition of remnantTempFiles) {
    await dropFile(s3Client, bucket, tempPartition);
  }
}

function getPreviousWindowStartDate(fetchSize) {
  const now = new Date();
  const { amount, unit } = processFetchSize(fetchSize);

  switch (unit) {
    case 'hour': {
      const d = new Date(now);
      d.setUTCHours(d.getUTCHours() - amount, 0, 0, 0);
      return d.toISOString();
    }

    case 'day': {
      const d = new Date(now);
      d.setUTCDate(d.getUTCDate() - amount);
      d.setUTCHours(0, 0, 0, 0);
      return d.toISOString();
    }

    case 'week': {
      const d = new Date(now);
      d.setUTCDate(d.getUTCDate() - 7 * amount);
      d.setUTCHours(0, 0, 0, 0);
      return d.toISOString();
    }

    case 'month': {
      const d = new Date(now);
      d.setUTCMonth(d.getUTCMonth() - amount);
      d.setUTCHours(0, 0, 0, 0);
      return d.toISOString();
    }

    case 'year': {
      const d = new Date(now);
      d.setUTCFullYear(d.getUTCFullYear() - amount);
      d.setUTCHours(0, 0, 0, 0);
      return d.toISOString();
    }

    default:
      throw new FDAError(
        400,
        'InvalidParam',
        `Invalid unit in window param: ${fetchSize}.`,
      );
  }
}

function getUpdateWindowQuery(query, timeColumn, latestFetchStartDate) {
  return `SELECT * FROM (${query}) q WHERE ${timeColumn} >= TIMESTAMP '${latestFetchStartDate}' AND ${timeColumn} < NOW()`;
}

function getMongoWindowCondition(timeColumn, latestFetchStartDate) {
  return {
    $expr: {
      $and: [
        { $gte: [`$${timeColumn}`, new Date(latestFetchStartDate)] },
        { $lt: [`$${timeColumn}`, '$$NOW'] },
      ],
    },
  };
}

function getUpdateMongoWindowQuery(query, timeColumn, latestFetchStartDate) {
  const { collection, filter, projection, aggregation } = query;
  const windowCondition = getMongoWindowCondition(
    timeColumn,
    latestFetchStartDate,
  );

  if (aggregation) {
    return {
      collection,
      aggregation: [{ $match: windowCondition }, ...aggregation],
    };
  }

  return {
    collection,
    filter: { $and: [filter, windowCondition] },
    ...(projection === undefined ? {} : { projection }),
  };
}

function buildPersistedSchema(sourceSchema) {
  const typesKnown = sourceSchema?.columnTypesKnown !== false;
  const schemaFields = Array.isArray(sourceSchema?.fields)
    ? sourceSchema.fields.filter(
        (field) =>
          typeof field?.name === 'string' &&
          field.name.length > 0 &&
          (!typesKnown ||
            (typeof field?.duckdbType === 'string' &&
              field.duckdbType.length > 0)),
      )
    : [];

  if (schemaFields.length === 0) {
    return null;
  }

  return schemaFields.map(({ name, duckdbType }) => ({
    name,
    type: typesKnown ? duckdbType : null,
  }));
}

function shouldValidateDACompatibility(fda) {
  return (
    (fda?.validationMode ?? FDA_VALIDATION_MODE_STRICT) !==
    FDA_VALIDATION_MODE_UNCHECKED
  );
}

async function uploadMongoCursorContentToObjectStorage(
  s3Client,
  bucket,
  path,
  reader,
) {
  let bytesFetched = 0;
  const uploadBody = new Transform({
    transform(chunk, encoding, callback) {
      bytesFetched += chunk.length;
      callback(null, chunk);
    },
  });
  const upload = newUpload(s3Client, bucket, `${path}.csv`, uploadBody, 5, 1);

  const uploadDone = upload.done();

  try {
    const columns = reader.columns || [];
    let wroteHeader = false;

    let rows = await reader.readNextChunk();
    while (rows.length > 0) {
      if (!wroteHeader) {
        if (columns.length > 0) {
          await writeCsvHeader(uploadBody, columns);
        }
        wroteHeader = true;
      }

      for (const row of rows) {
        const csvLine = columns
          .map((column) => escapeCsvValue(row[column]))
          .join(',');
        await writeTextChunk(uploadBody, `${csvLine}\n`);
      }

      rows = await reader.readNextChunk();
    }

    if (!wroteHeader && columns.length > 0) {
      await writeCsvHeader(uploadBody, columns);
    }

    uploadBody.end();
    await uploadDone;
    return bytesFetched;
  } catch (error) {
    uploadBody.destroy(error);
    const uploadError = await uploadDone.then(
      () => undefined,
      (err) => err,
    );
    throw (
      storageQuotaErrorFor(uploadError, bucket) ??
      storageQuotaErrorFor(error, bucket) ??
      new FDAError(
        503,
        'UploadError',
        `Error uploading FDA to object storage: ${error.message}`,
      )
    );
  } finally {
    await reader.close();
  }
}

async function uploadCsvContentToObjectStorage(s3Client, bucket, path, body) {
  const uploadBody = new PassThrough();
  const upload = newUpload(s3Client, bucket, `${path}.csv`, uploadBody, 5, 1);

  try {
    uploadBody.write(body);
    uploadBody.end();
    await upload.done();
  } catch (error) {
    uploadBody.destroy(error);
    throw (
      storageQuotaErrorFor(error, bucket) ??
      new FDAError(
        503,
        'UploadError',
        `Error uploading FDA to object storage: ${error.message}`,
      )
    );
  }
}

async function uploadFileToObjectStorage(s3Client, bucket, key, filePath) {
  let body;
  try {
    const file = await fs.promises.open(filePath);
    body = file.createReadStream({ autoClose: true });
    await newUpload(
      s3Client,
      bucket,
      key,
      body,
      Number(config.fileUpload?.partSizeMB) || 10,
      Number(config.fileUpload?.queueSize) || 1,
    ).done();
  } catch (error) {
    throw (
      storageQuotaErrorFor(error, bucket) ??
      new FDAError(
        503,
        'UploadError',
        `Error uploading file to object storage: ${error.message}`,
      )
    );
  } finally {
    body?.destroy();
  }
}

function getUploadTmpPath(fdaId, servicePath) {
  return `tmp/${getFDAStoragePath(fdaId, servicePath)}.upload`;
}

async function createMongoFDAReader(
  service,
  datasourceId,
  query,
  timeColumn,
  { limit } = {},
) {
  const datasource = await resolveDatasource(service, datasourceId);

  validateMongoFDAContract(query, timeColumn);

  return await createMongoCursorReader(datasource.config, query, {
    limit,
  });
}

export async function deleteFDA(service, fdaId, visibility, servicePath) {
  let targetServicePath = normalizeServicePath(servicePath);

  if (visibility !== undefined || servicePath !== undefined) {
    const fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
    targetServicePath = fda.servicePath;
  }

  const storedFDA = await retrieveFDA(service, fdaId, targetServicePath);

  if (!service || !storedFDA?._id) {
    throw new FDAError(
      404,
      'FDANotFound',
      `FDA ${fdaId} of the service ${service} not found.`,
    );
  }

  const claimedFDA = await claimFDAForDeletion(
    service,
    fdaId,
    targetServicePath,
  );

  if (!claimedFDA) {
    throw new FDAError(
      409,
      'FDAProcessing',
      `FDA ${fdaId} cannot be deleted while it is being processed (status ${storedFDA.status})`,
    );
  }

  await dropFDAStorage(service, fdaId, targetServicePath);

  await removeFDA(service, fdaId, targetServicePath);

  await cancelFDARecurringJobs(service, fdaId, targetServicePath);
}

async function dropFDAStorage(service, fdaId, servicePath) {
  const bucketName = getBucketNameFromService(service);
  const s3Client = await getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  // This way we remove FDAs independently of if theyre partitioned or not
  const storagePath = getFDAStoragePath(fdaId, servicePath);
  const allObjects = await listObjectsWithSize(
    s3Client,
    bucketName,
    storagePath,
  );
  // Filter strictly to objects belonging to this FDA only, preventing
  // accidental deletion of sibling FDAs whose IDs share a common prefix
  // (e.g. fda_test and fda_test_1 both match the prefix "fda_test").
  const objectsToDelete = allObjects.filter(
    ({ key }) =>
      key.startsWith(`${storagePath}/`) || key.startsWith(`${storagePath}.`),
  );
  const objPaths = objectsToDelete.map(({ key }) => key);
  await dropFiles(s3Client, bucketName, objPaths);
  logger.info(
    {
      service,
      fdaId,
      deletedFiles: objectsToDelete.length,
      deletedBytes: objectsToDelete.reduce(
        (total, { size }) => total + size,
        0,
      ),
    },
    'FDA storage objects deleted',
  );
  await cleanTmpFolder(s3Client, bucketName, `tmp/${storagePath}.parquet`);
  await cleanTmpFolder(
    s3Client,
    bucketName,
    getUploadTmpPath(fdaId, servicePath),
  );
}

async function cancelFDARecurringJobs(service, fdaId, servicePath) {
  const agenda = getAgenda();
  for (const jobName of [
    'refresh-fda-recurring',
    'consistency-refresh-fda-recurring',
    'clean-partition-recurring',
  ]) {
    await agenda.cancel(
      buildFDAJobCancelFilter(jobName, service, fdaId, servicePath),
    );
  }
}

export async function getDAs(service, fdaId, visibility, servicePath) {
  if (visibility !== undefined || servicePath !== undefined) {
    await getAccessibleFDA(service, fdaId, visibility, servicePath);
  }

  return retrieveDAs(service, fdaId, servicePath);
}

export async function getDA(service, fdaId, daId, visibility, servicePath) {
  if (visibility !== undefined || servicePath !== undefined) {
    await getAccessibleFDA(service, fdaId, visibility, servicePath);
  }

  const da = await retrieveDA(service, fdaId, daId, servicePath);
  if (da) {
    da.id = daId;
  } else {
    throw new FDAError(
      404,
      'DaNotFound',
      `DA ${daId} not found in FDA ${fdaId} and service ${service}.`,
    );
  }

  return da;
}

export async function putDA(
  service,
  fdaId,
  daId,
  description,
  userQuery,
  params,
  visibility,
  servicePath,
  timeRange,
) {
  const conn = await getDBConnection();

  try {
    let fda;

    if (visibility !== undefined || servicePath !== undefined) {
      fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
    }

    if (!fda) {
      fda = await retrieveFDA(service, fdaId, servicePath);
    }

    assertFixedDANotModified(fda, daId);
    const normalizedParams = checkParams(params);
    const normalizedTimeRange = checkTimeRange(timeRange, normalizedParams);
    validateDAParamBindings(userQuery, normalizedParams || []);
    await validateDAQueryForFDA(conn, {
      fda,
      service,
      fdaId,
      userQuery,
      servicePath,
    });
    await updateDA(
      service,
      fdaId,
      servicePath,
      daId,
      description,
      userQuery,
      normalizedParams,
      normalizedTimeRange ?? null,
    );
  } finally {
    await releaseDBConnection(conn);
  }
}

export async function deleteDA(service, fdaId, daId, visibility, servicePath) {
  if (visibility !== undefined || servicePath !== undefined) {
    const fda = await getAccessibleFDA(service, fdaId, visibility, servicePath);
    assertFixedDANotModified(fda, daId);
  }

  await removeDA(service, fdaId, daId, servicePath);
}

export async function cleanPartition(
  service,
  fdaId,
  windowSize,
  objStgConf,
  servicePath,
) {
  if (!objStgConf?.partition) {
    // DEBATE: With no partitioned folders doesn't make much sense to clean cause we'd had a FDA with no file
    throw new FDAError(
      400,
      'CleaningError',
      `Removing a non partitioned FDA ${fdaId}.`,
    );
  }

  const cutoff = new Date(getPreviousWindowStartDate(windowSize));
  if (!cutoff) {
    /* c8 ignore next 5 */
    throw new FDAError(
      400,
      'CleaningError',
      'Incorrect window size in refresh policy.',
    );
  }

  /* c8 ignore next 6 */
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const bucketName = getBucketNameFromService(service);

  /* c8 ignore next 10 */
  const cleanPartitionStoragePath = `${getFDAStoragePath(fdaId, servicePath)}.parquet`;
  const allPartitionPaths = await listObjects(
    s3Client,
    bucketName,
    cleanPartitionStoragePath,
  );
  // Filter strictly to objects belonging to this FDA only (same prefix-collision guard as deleteFDA)
  const objPaths = allPartitionPaths.filter((key) =>
    key.startsWith(`${cleanPartitionStoragePath}/`),
  );

  const partitionsToRemove = [];
  for (const path of objPaths) {
    const partitionDate = extractDate(path);

    if (partitionDate < cutoff) {
      partitionsToRemove.push(path);
    }
  }
  await dropFiles(s3Client, bucketName, partitionsToRemove);
  await measureFDAStorageSafely(service, fdaId, servicePath);
}

async function publishTmpFile(s3Client, bucket, path) {
  const tmpKey = `tmp/${path}.parquet`;
  await moveObject(s3Client, bucket, `${bucket}/${tmpKey}`, `${path}.parquet`);
  await dropFile(s3Client, bucket, tmpKey);
}

async function publishTmpPartitions(
  s3Client,
  bucket,
  path,
  partition,
  dropStalePartitions,
) {
  const objectsList = await listObjects(
    s3Client,
    bucket,
    `tmp/${path}.parquet/`,
  );
  const hasRealPartitionedParquet = objectsList.some((key) =>
    key.endsWith('.parquet'),
  );
  const previousPartitions = await listObjects(
    s3Client,
    bucket,
    `${path}.parquet/`,
  );
  for (const tempPartition of objectsList) {
    await moveObject(
      s3Client,
      bucket,
      `${bucket}/${tempPartition}`,
      tempPartition.replace('tmp/', ''),
    );
    await dropFile(s3Client, bucket, tempPartition);
  }

  const rewrittenPartitions = new Set(
    objectsList.map((key) => key.replace('tmp/', '')),
  );
  const rewrittenDirs = new Set(
    [...rewrittenPartitions].map((key) => key.slice(0, key.lastIndexOf('/'))),
  );
  await dropFiles(
    s3Client,
    bucket,
    previousPartitions.filter(
      (key) =>
        !rewrittenPartitions.has(key) &&
        (dropStalePartitions ||
          rewrittenDirs.has(key.slice(0, key.lastIndexOf('/')))),
    ),
  );

  if (hasRealPartitionedParquet) {
    await dropFile(
      s3Client,
      bucket,
      `${path}/${getSchemaPartitionPath(partition)}/schema.parquet`,
    );
  }
}

async function uploadTableToObjStg(
  service,
  datasourceId,
  query,
  bucket,
  path,
  fdaId,
  servicePath,
  timeColumn,
  objStgConf,
  rebuildSchema,
  fetchLock,
) {
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const datasource = await resolveDatasource(service, datasourceId);
  const fda = await retrieveFDA(service, fdaId, servicePath);
  const schemaFields =
    rebuildSchema ?? normalizePersistedSchemaFields(fda?.schema);
  await updateFDAStatus({ service, fdaId, servicePath, progress: 20 });

  let bytesFetched;
  if (datasource.type === 'postgres') {
    bytesFetched = await uploadTable(
      s3Client,
      bucket,
      datasource.config,
      query,
      path,
    );
  } else {
    const reader = await createMongoFDAReader(
      service,
      datasourceId,
      query,
      timeColumn,
    );
    bytesFetched = await uploadMongoCursorContentToObjectStorage(
      s3Client,
      bucket,
      path,
      reader,
    );
  }

  const conn = await getDBConnection();
  try {
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'transforming',
      progress: 60,
    });

    // DuckDB cant overwrite files in Minio, so we write them in a tmp path and then move them.
    const parquetPath = getPath(bucket, `tmp/${path}.parquet`, '');

    const csvPath = getPath(bucket, path, '.csv');
    if (datasource.type === 'postgres' && schemaFields.length > 0) {
      await copyQueryToParquet(
        conn,
        buildTypedCsvSourceQuery(csvPath, schemaFields),
        parquetPath,
        timeColumn,
        objStgConf?.partition,
        objStgConf?.compression,
      );
    } else {
      await toParquet(
        conn,
        csvPath,
        parquetPath,
        timeColumn,
        objStgConf?.partition,
        objStgConf?.compression,
      );
    }

    await assertFetchLockOwned(fetchLock);
    await dropFile(s3Client, bucket, `${path}.csv`);

    if (objStgConf?.partition) {
      await publishTmpPartitions(
        s3Client,
        bucket,
        path,
        objStgConf.partition,
        Boolean(rebuildSchema),
      );
    } else {
      await publishTmpFile(s3Client, bucket, path);
    }

    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'uploading',
      progress: 80,
    });
    // DuckDb doesn't replace one row parquet snippet with partitioned file, so we remove it by hand
    if (objStgConf?.partition) {
      await dropFile(s3Client, bucket, `${path}.parquet`);
    }
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }
    throw (
      storageQuotaErrorFor(e, bucket) ??
      new FDAError(500, 'UploadError', e.message)
    );
  } finally {
    await releaseDBConnection(conn);
  }
  return bytesFetched ?? 0;
}

function ensureFDAReadyForQuery(fda, daId, service) {
  if (isMaterializedOnDemand(fda)) {
    assertDAExists(fda, daId, service);
    return waitForOnDemandData(fda);
  }

  // Queries are blocked only before the first successful fetch.
  if (!fda.lastFetch) {
    throw new FDAError(
      409,
      'FDAUnavailable',
      `FDA ${fda.fdaId} is not queryable yet because the first fetch has not completed`,
    );
  }
  return fda;
}

function assertDAExists(fda, daId, service) {
  if (!fda.das?.[daId]?.query) {
    throw new FDAError(
      404,
      'DaNotFound',
      `DA ${daId} does not exist in FDA ${fda.fdaId} with service ${service}.`,
    );
  }
}

function isMaterializedOnDemand(fda) {
  return fda.lazy === true || fda.refreshPolicy?.type === 'onDemand';
}

function getOnDemandMaxAgeMs(fda) {
  if (fda.refreshPolicy?.type !== 'onDemand') {
    return null;
  }

  return convertRefreshIntervalToMs(fda.refreshPolicy.params?.maxAge);
}

function hasFreshData(fda) {
  if (!fda.lastFetch) {
    return false;
  }

  const maxAgeMs = getOnDemandMaxAgeMs(fda);
  return (
    maxAgeMs === null ||
    Date.now() - new Date(fda.lastFetch).getTime() < maxAgeMs
  );
}

async function waitForOnDemandData(fda) {
  const { service, fdaId, servicePath } = fda;
  const deadline = Date.now() + config.onDemand.waitTimeoutMs;
  let current = fda;

  for (;;) {
    if (hasFreshData(current)) {
      return current;
    }

    if (current.status === 'deleting') {
      throw onDemandUnavailableError(fdaId);
    }

    if (
      !isRefreshInProgress(current) &&
      !(await requestOnDemandRefresh(current))
    ) {
      current = await reloadAfterLostRefreshClaim(current);

      if (hasFreshData(current)) {
        return current;
      }
    }

    if (Date.now() >= deadline) {
      throw onDemandUnavailableError(fdaId);
    }

    await delay(config.onDemand.pollIntervalMs);
    current = await getStoredFDA(service, fdaId, servicePath);
  }
}

async function reloadAfterLostRefreshClaim({ service, fdaId, servicePath }) {
  const current = await getStoredFDA(service, fdaId, servicePath);

  if (!hasFreshData(current) && current.status === 'failed') {
    logger.error(
      { fdaId, service, servicePath, error: current.error },
      'On-demand materialization failed',
    );
    throw new FDAError(
      503,
      'FDAMaterializationFailed',
      `FDA ${fdaId} could not be materialized. Retry later or check the FDA status.`,
    );
  }

  return current;
}

function isRefreshInProgress(fda) {
  if (fda.status === 'pending') {
    const pendingSince = new Date(fda.pendingSince ?? 0).getTime();
    return Date.now() - pendingSince < FDA_ON_DEMAND_PENDING_TIMEOUT_MS;
  }

  return FDA_REFRESH_IN_PROGRESS_STATUSES.includes(fda.status);
}

function onDemandUnavailableError(fdaId) {
  return new FDAError(
    409,
    'FDAUnavailable',
    `FDA ${fdaId} is not queryable yet because its data is being materialized`,
  );
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function requestOnDemandRefresh(
  fda,
  { ignoreRetryBackoff = false } = {},
) {
  const { service, fdaId, servicePath } = fda;
  const now = Date.now();
  const maxAgeMs = getOnDemandMaxAgeMs(fda);
  const retryBackoffMs = ignoreRetryBackoff
    ? 0
    : config.onDemand.retryBackoffMs;

  const claimed = await claimOnDemandRefresh({
    service,
    fdaId,
    servicePath,
    staleBefore: maxAgeMs === null ? null : new Date(now - maxAgeMs),
    retryBefore: new Date(now - retryBackoffMs),
    pendingBefore: new Date(now - FDA_ON_DEMAND_PENDING_TIMEOUT_MS),
  });

  if (!claimed) {
    return false;
  }

  try {
    const datasource = await resolveDatasource(
      service,
      claimed.datasourceId ?? DEFAULT_DATASOURCE_ID,
    );

    if (isIncrementalOnDemandRefresh(claimed)) {
      await enqueueIncrementalOnDemandRefresh(claimed, datasource);
    } else {
      await scheduleFDAJobs({
        fdaId,
        query: claimed.query,
        service,
        servicePath,
        timeColumn: claimed.timeColumn,
        refreshPolicy: claimed.refreshPolicy,
        objStgConf: claimed.objStgConf,
        datasource,
      });
    }
  } catch (err) {
    await releaseOnDemandRefresh({
      service,
      fdaId,
      servicePath,
      status: claimed.status,
    });
    throw err;
  }

  logger.info(
    { fdaId, service, servicePath },
    'On-demand materialization requested',
  );
  return true;
}

function isIncrementalOnDemandRefresh(fda) {
  return (
    fda.refreshPolicy?.type === 'onDemand' &&
    Boolean(fda.objStgConf?.partition) &&
    Boolean(fda.lastFetch)
  );
}

async function enqueueIncrementalOnDemandRefresh(fda, datasource) {
  const { fdaId, service, servicePath, timeColumn, refreshPolicy, objStgConf } =
    fda;
  const start = getIncrementalOnDemandStart(fda);
  const query =
    datasource.type === 'mongodb'
      ? getUpdateMongoWindowQuery(fda.query, timeColumn, start)
      : getUpdateWindowQuery(fda.query, timeColumn, start);
  const agenda = getAgenda();

  await agenda.now('refresh-fda', {
    fdaId,
    query,
    service,
    servicePath,
    timeColumn,
    refreshPolicy,
    objStgConf,
    datasourceId: datasource.datasourceId ?? DEFAULT_DATASOURCE_ID,
  });

  if (refreshPolicy.params?.windowSize) {
    await agenda.now('clean-partition', {
      fdaId,
      service,
      servicePath,
      windowSize: refreshPolicy.params.windowSize,
      objStgConf,
    });
  }
}

function getIncrementalOnDemandStart(fda) {
  const { refreshPolicy, objStgConf } = fda;
  const partitionStart = getPartitionStart(
    new Date(fda.lastFetchStartedAt ?? fda.lastFetch),
    objStgConf.partition,
  );

  if (!refreshPolicy.params?.windowSize) {
    return partitionStart.toISOString();
  }

  const windowStart = new Date(
    getPreviousWindowStartDate(refreshPolicy.params.windowSize),
  );
  return new Date(Math.max(partitionStart, windowStart)).toISOString();
}

export function getPartitionStart(date, partition) {
  const year = date.getUTCFullYear();

  switch (partition) {
    case 'day':
      return new Date(Date.UTC(year, date.getUTCMonth(), date.getUTCDate()));
    case 'week': {
      const daysSinceMonday = (date.getUTCDay() + 6) % 7;
      const monday = new Date(
        Date.UTC(year, date.getUTCMonth(), date.getUTCDate() - daysSinceMonday),
      );
      const yearStart = new Date(Date.UTC(year, 0, 1));
      return new Date(Math.max(monday, yearStart));
    }
    case 'month':
      return new Date(Date.UTC(year, date.getUTCMonth(), 1));
    case 'year':
      return new Date(Date.UTC(year, 0, 1));
    default:
      throw new FDAError(
        400,
        'PartitionError',
        `Invalid partition type: ${partition}.`,
      );
  }
}

export async function getStoredFDA(service, fdaId, servicePath) {
  const fda = await retrieveFDA(service, fdaId, servicePath);

  if (!fda) {
    throw new FDAError(
      404,
      'FDANotFound',
      `FDA ${fdaId} not found in service ${service}`,
    );
  }

  return fda;
}

async function getAccessibleFDA(service, fdaId, visibility, servicePath) {
  const normalizedVisibility = normalizeVisibility(visibility);
  const normalizedServicePath = normalizeServicePath(servicePath);
  const fda = await retrieveFDA(service, fdaId, normalizedServicePath);

  if (!fda) {
    const sameIdCandidates = (await retrieveFDAs(service)).filter(
      (candidate) => candidate.fdaId === fdaId,
    );

    if (sameIdCandidates.length === 0) {
      throw new FDAError(
        404,
        'FDANotFound',
        `FDA ${fdaId} not found in service ${service}`,
      );
    }

    const hasMatchingVisibility = sameIdCandidates.some(
      (candidate) =>
        normalizeVisibility(candidate.visibility) === normalizedVisibility,
    );

    if (!hasMatchingVisibility) {
      throw new FDAError(
        403,
        'VisibilityMismatch',
        `FDA ${fdaId} does not belong to ${normalizedVisibility}`,
      );
    }

    throw new FDAError(
      403,
      'ServicePathMismatch',
      `FDA ${fdaId} does not belong to servicePath ${normalizedServicePath}`,
    );
  }

  if (normalizeVisibility(fda.visibility) !== normalizedVisibility) {
    throw new FDAError(
      403,
      'VisibilityMismatch',
      `FDA ${fdaId} does not belong to ${normalizedVisibility}`,
    );
  }

  if (normalizeServicePath(fda.servicePath) !== normalizedServicePath) {
    throw new FDAError(
      403,
      'ServicePathMismatch',
      `FDA ${fdaId} does not belong to servicePath ${normalizedServicePath}`,
    );
  }

  return fda;
}

async function createParquet(
  service,
  fdaId,
  query,
  servicePath,
  datasourceId,
  timeColumn,
  objStgConf,
  sourceSchema,
) {
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const storagePath = getFDAStoragePath(fdaId, servicePath);
  const bucketName = getBucketNameFromService(service);
  const datasource = await resolveDatasource(service, datasourceId);
  const parquetPath = getPath(bucketName, storagePath, '.parquet');

  const typedEmptyQuery = buildTypedEmptyQueryFromSchema(sourceSchema);
  if (typedEmptyQuery) {
    const conn = await getDBConnection();
    try {
      await copyQueryToParquet(
        conn,
        typedEmptyQuery,
        parquetPath,
        timeColumn,
        objStgConf?.partition,
        objStgConf?.compression,
      );
    } finally {
      await releaseDBConnection(conn);
    }

    return;
  }

  if (datasource.type === 'postgres') {
    const oneRowQuery = buildZeroRowQuery(query);
    await uploadTable(
      s3Client,
      bucketName,
      datasource.config,
      oneRowQuery,
      storagePath,
    );
  } else {
    const reader = await createMongoFDAReader(
      service,
      datasourceId,
      query,
      timeColumn,
      { limit: 1 },
    );
    await uploadMongoCursorContentToObjectStorage(
      s3Client,
      bucketName,
      storagePath,
      reader,
    );
  }

  const conn = await getDBConnection();
  try {
    await toParquet(
      conn,
      getPath(bucketName, storagePath, '.csv'),
      parquetPath,
      timeColumn,
      objStgConf?.partition,
      objStgConf?.compression,
    );

    await dropFile(s3Client, bucketName, `${storagePath}.csv`);
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }
    throw (
      storageQuotaErrorFor(e, bucketName) ??
      new FDAError(500, 'UploadError', e.message)
    );
  } finally {
    await releaseDBConnection(conn);
  }
}

function buildZeroRowQuery(query) {
  const normalizedQuery = query.trim().replace(/;+\s*$/, '');

  // Schema-only bootstrap keeps creation validation synchronous without row materialization.
  return `SELECT * FROM (${normalizedQuery}) AS fda_one_row LIMIT 0`;
}

function isValidDuckDBType(type) {
  return /^[A-Za-z0-9_,()\s]+$/.test(type);
}

function buildTypedEmptyQueryFromSchema(sourceSchema) {
  const fields = Array.isArray(sourceSchema?.fields)
    ? sourceSchema.fields.filter(
        (field) =>
          typeof field?.name === 'string' &&
          field.name.length > 0 &&
          typeof field?.duckdbType === 'string' &&
          field.duckdbType.length > 0,
      )
    : [];

  if (fields.length === 0) {
    return null;
  }

  const projections = fields.map(({ name, duckdbType }) => {
    if (!isValidDuckDBType(duckdbType)) {
      throw new FDAError(
        500,
        'InvalidSchemaType',
        `Invalid schema type for column ${name}: ${duckdbType}`,
      );
    }

    return `CAST(NULL AS ${duckdbType}) AS ${quoteDuckDBIdentifier(name)}`;
  });

  return `SELECT ${projections.join(', ')} WHERE FALSE`;
}

function normalizePersistedSchemaFields(schema) {
  if (!Array.isArray(schema)) {
    return [];
  }

  return schema.filter(
    (field) =>
      typeof field?.name === 'string' &&
      field.name.length > 0 &&
      typeof field?.type === 'string' &&
      field.type.length > 0 &&
      isValidDuckDBType(field.type),
  );
}

function quoteSqlStringLiteral(value) {
  return `'${String(value).replaceAll("'", "''")}'`;
}

function buildTypedCsvSourceQuery(csvPath, schemaFields) {
  const columnsConf = schemaFields
    .map(
      ({ name, type }) =>
        `${quoteSqlStringLiteral(name)}: ${quoteSqlStringLiteral(type)}`,
    )
    .join(', ');

  return `SELECT * FROM read_csv('s3://${csvPath}', header = true, delim = ',', quote = '"', escape = '"', columns = {${columnsConf}})`;
}

async function buildDefaultDataAccessDefinition(
  service,
  fdaId,
  servicePath,
  timeColumn,
  objStgConf,
  schemaOverride,
) {
  const schemaFields = normalizeDefaultDASchemaFields(schemaOverride);
  const normalizedOverrideColumns = schemaFields.map(({ name }) => name);

  const columns =
    normalizedOverrideColumns.length > 0
      ? normalizedOverrideColumns
      : await getFDAColumnNamesFromStorage(
          service,
          fdaId,
          servicePath,
          objStgConf,
        );
  const columnTypes =
    schemaOverride?.columnTypesKnown === false
      ? new Map()
      : new Map(
          schemaFields
            .filter(({ type }) => typeof type === 'string' && type.length > 0)
            .map(({ name, type }) => [name, type]),
        );

  const resolvedTimeColumn = resolveDefaultDATimeColumnName(
    timeColumn,
    columns,
  );
  const reservedParamNames = ['pageSize', 'pageStart'];
  if (resolvedTimeColumn) {
    reservedParamNames.push('start', 'finish');
  }

  if (columns.length === 0) {
    const params = reservedParamNames.map((name) => {
      if (name === 'pageSize') {
        return { name, default: '9223372036854775807' };
      }

      if (name === 'pageStart') {
        return { name, default: 0 };
      }

      return { name, default: null };
    });

    return {
      query:
        'SELECT *, COUNT(*) OVER() as __total LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)',
      params,
    };
  }

  const usedParamNames = new Set(reservedParamNames);
  const params = [];
  const filters = [];

  for (const columnName of columns) {
    const baseName = sanitizeDefaultDAParamBaseName(columnName);
    const paramName = getUniqueDefaultDAParamName(baseName, usedParamNames);
    const quotedColumnName = quoteDuckDBIdentifier(columnName);
    const isResolvedTimeColumn =
      resolvedTimeColumn && columnName === resolvedTimeColumn;

    params.push({ name: paramName, default: null });
    if (isResolvedTimeColumn) {
      filters.push(
        `($${paramName} IS NULL OR DATE_TRUNC('millisecond', CAST(${quotedColumnName} AS TIMESTAMP)) = DATE_TRUNC('millisecond', CAST($${paramName} AS TIMESTAMP)))`,
      );
    } else if (columnTypes.has(columnName)) {
      const columnType = columnTypes.get(columnName);
      filters.push(
        `($${paramName} IS NULL OR ${quotedColumnName} IN (SELECT CAST(value AS ${columnType}) FROM unnest(string_split($${paramName}, ',')) AS split(value)))`,
      );
    } else {
      filters.push(
        `($${paramName} IS NULL OR ${quotedColumnName} = $${paramName})`,
      );
    }
  }

  if (resolvedTimeColumn) {
    const quotedTimeColumn = quoteDuckDBIdentifier(resolvedTimeColumn);
    params.push(
      { name: 'start', default: null },
      { name: 'finish', default: null },
    );
    filters.push(
      `($start IS NULL OR CAST(${quotedTimeColumn} AS TIMESTAMP) >= CAST($start AS TIMESTAMP))`,
      `($finish IS NULL OR CAST(${quotedTimeColumn} AS TIMESTAMP) <= CAST($finish AS TIMESTAMP))`,
    );
  }

  params.push(
    { name: 'pageSize', default: '9223372036854775807' },
    { name: 'pageStart', default: 0 },
  );

  const whereClause =
    filters.length > 0 ? ` WHERE ${filters.join(' AND ')}` : '';

  const definition = {
    query: `SELECT *, COUNT(*) OVER() as __total${whereClause} LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
    params,
  };
  if (resolvedTimeColumn) {
    definition.timeRange = { start: 'start', finish: 'finish' };
  }

  return definition;
}

function normalizeDefaultDASchemaFields(schemaOverride) {
  if (Array.isArray(schemaOverride?.fields)) {
    return schemaOverride.fields
      .map((field) => normalizeDefaultDASchemaField(field, 'duckdbType'))
      .filter(Boolean);
  }

  if (Array.isArray(schemaOverride?.columns)) {
    return schemaOverride.columns
      .map((field) => normalizeDefaultDASchemaField(field, 'type'))
      .filter(Boolean);
  }

  if (Array.isArray(schemaOverride)) {
    return schemaOverride
      .map((field) => normalizeDefaultDASchemaField(field, 'type'))
      .filter(Boolean);
  }

  return [];
}

function normalizeDefaultDASchemaField(field, typeKey) {
  if (typeof field === 'string') {
    return { name: field, type: null };
  }

  const name = field?.name;
  if (typeof name !== 'string' || name.length === 0) {
    return null;
  }

  const type = field?.[typeKey] ?? field?.duckdbType ?? field?.type ?? null;
  return {
    name,
    type:
      typeof type === 'string' && type.length > 0 && isValidDuckDBType(type)
        ? type
        : null,
  };
}

function resolveDefaultDATimeColumnName(timeColumn, columns) {
  if (typeof timeColumn !== 'string' || timeColumn.length === 0) {
    return null;
  }

  const exactMatch = columns.find((column) => column === timeColumn);
  if (exactMatch) {
    return exactMatch;
  }

  const lowerTimeColumn = timeColumn.toLowerCase();
  return (
    columns.find(
      (column) =>
        typeof column === 'string' && column.toLowerCase() === lowerTimeColumn,
    ) || null
  );
}

async function getFDASchemaFromStorage(
  service,
  fdaId,
  servicePath,
  objStgConf,
  { hivePartitioning = true } = {},
) {
  const conn = await getDBConnection();
  try {
    const storagePath = getFDAStoragePath(fdaId, servicePath);
    const bucketName = getBucketNameFromService(service);
    const parquetPath = objStgConf?.partition
      ? `s3://${bucketName}/${storagePath}.parquet/**/*.parquet`
      : `s3://${bucketName}/${storagePath}.parquet`;
    const safeParquetPath = parquetPath.replaceAll("'", "''");
    const hiveOption = hivePartitioning ? '' : ', hive_partitioning = false';
    const readOptions = objStgConf?.partition
      ? `${hiveOption}, union_by_name = true`
      : '';
    const describeResult = await conn.run(
      `DESCRIBE SELECT * FROM read_parquet('${safeParquetPath}'${readOptions})`,
    );

    const describeRows = await Promise.resolve(
      describeResult.getRowObjectsJson(),
    );

    return describeRows
      .map((row) => ({
        name: row?.column_name ?? row?.columnName ?? row?.name ?? row?.column,
        type: row?.column_type ?? row?.columnType ?? row?.type,
      }))
      .filter(({ name }) => typeof name === 'string' && name.length > 0);
  } finally {
    await releaseDBConnection(conn);
  }
}

async function getFDAColumnNamesFromStorage(
  service,
  fdaId,
  servicePath,
  objStgConf,
) {
  const schema = await getFDASchemaFromStorage(
    service,
    fdaId,
    servicePath,
    objStgConf,
  );

  return schema.map(({ name }) => name);
}

// Refresh the persisted schema from the materialized Parquet
async function refreshFDASchemaFromStorage(
  service,
  fdaId,
  servicePath,
  objStgConf,
) {
  try {
    const fda = await retrieveFDA(service, fdaId, servicePath);
    if (fda?.validationMode === FDA_VALIDATION_MODE_UNCHECKED) {
      return;
    }

    // Exclude Hive partition columns.
    const schema = await getFDASchemaFromStorage(
      service,
      fdaId,
      servicePath,
      objStgConf,
      { hivePartitioning: false },
    );

    const isFullyTyped = schema.every(
      ({ type }) =>
        typeof type === 'string' && type.length > 0 && isValidDuckDBType(type),
    );

    if (schema.length === 0 || !isFullyTyped) {
      return;
    }

    await updateFDASchema(service, fdaId, servicePath, schema);
  } catch (error) {
    logger.warn(
      { err: error, fdaId },
      'Could not derive FDA schema from storage, keeping the previous one',
    );
  }
}

function getSchemaPartitionPath(partitionType) {
  const partitionPaths = {
    day: 'year=9999/month=12/day=31',
    week: 'year=9999/week=9999-52',
    month: 'year=9999/month=12',
    year: 'year=9999',
  };

  return partitionPaths[partitionType] ?? partitionPaths.year;
}

function quoteDuckDBIdentifier(identifier) {
  return `"${String(identifier).replaceAll('"', '""')}"`;
}

function sanitizeDefaultDAParamBaseName(columnName) {
  const normalized = String(columnName)
    .toLowerCase()
    .replaceAll(/[^a-z0-9_]/g, '_')
    .replaceAll(/_+/g, '_')
    .replaceAll(/(?:^_)|(?:_$)/g, '');

  if (!normalized) {
    return 'col';
  }

  if (/^\d/.test(normalized)) {
    return `col_${normalized}`;
  }

  return normalized;
}

function getUniqueDefaultDAParamName(baseName, usedParamNames) {
  let candidate = baseName;
  let suffix = 2;

  while (usedParamNames.has(candidate)) {
    candidate = `${baseName}_${suffix}`;
    suffix += 1;
  }

  usedParamNames.add(candidate);
  return candidate;
}

async function rollbackFDAProvisioning(service, fdaId, servicePath) {
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const storagePath = getFDAStoragePath(fdaId, servicePath);
  const bucketName = getBucketNameFromService(service);

  const rollbackResults = await Promise.allSettled([
    dropFile(s3Client, bucketName, `${storagePath}.csv`),
    dropFile(s3Client, bucketName, `${storagePath}.parquet`),
    removeFDA(service, fdaId, servicePath),
  ]);

  const mongoRollbackResult = rollbackResults[2];
  if (mongoRollbackResult.status === 'rejected') {
    throw mongoRollbackResult.reason;
  }
}

function assertFDAIsCached(fda, fdaId) {
  if (fda?.cached === false) {
    throw new FDAError(
      409,
      'FDAOnlyFresh',
      `FDA ${fdaId} is configured as only-fresh and does not support this operation.`,
    );
  }
}

const getPath = (bucket, path, extension) => {
  const cleanBucket = bucket?.endsWith('/') ? bucket.slice(0, -1) : bucket;
  const cleanPath = path?.startsWith('/') ? path.slice(1) : path;
  return `${cleanBucket}/${cleanPath}${extension}`;
};

async function scheduleFDAJobs(jobConf) {
  const {
    fdaId,
    query,
    service,
    servicePath,
    timeColumn,
    refreshPolicy,
    objStgConf,
    datasource,
  } = jobConf;

  const agenda = getAgenda();

  const { firstQuery } = resolveRefreshQueries(
    datasource,
    refreshPolicy,
    query,
    timeColumn,
  );

  // 0. Execute first fetch immediately (fetch all data inside window if windowSize is defined, otherwise fetch all data)
  await agenda.now('refresh-fda', {
    fdaId,
    query: firstQuery,
    service,
    servicePath,
    timeColumn,
    refreshPolicy,
    objStgConf,
    datasourceId: datasource.datasourceId ?? DEFAULT_DATASOURCE_ID,
  });

  await scheduleRecurringFDAJobs(jobConf);
}

async function scheduleRecurringFDAJobs({
  fdaId,
  service,
  servicePath,
  timeColumn,
  refreshPolicy,
  objStgConf,
  datasource,
}) {
  const { refreshInterval, windowSize, consistencyRefreshInterval } =
    refreshPolicy?.params || {};

  const agenda = getAgenda();

  if (refreshPolicy?.type === 'interval' || refreshPolicy?.type === 'window') {
    // 1. Recurring fetch job (incremental fetches)
    const refreshJob = agenda.create('refresh-fda-recurring', {
      fdaId,
      service,
      servicePath,
      timeColumn,
      refreshPolicy,
      objStgConf,
      datasourceId: datasource.datasourceId ?? DEFAULT_DATASOURCE_ID,
    });

    refreshJob.unique(
      buildFDAJobFilter('refresh-fda-recurring', service, fdaId, servicePath),
    );
    refreshJob.repeatEvery(refreshInterval, { skipImmediate: true });
    await refreshJob.save();

    // 2. Consistency refresh job if applicable (fech all data inside windowSize if windowSize is defined, otherwise fetch all data)
    if (consistencyRefreshInterval) {
      const consistencyRefreshJob = agenda.create(
        'consistency-refresh-fda-recurring',
        {
          fdaId,
          service,
          servicePath,
          timeColumn,
          refreshPolicy,
          objStgConf,
          datasourceId: datasource.datasourceId ?? DEFAULT_DATASOURCE_ID,
        },
      );

      consistencyRefreshJob.unique(
        buildFDAJobFilter(
          'consistency-refresh-fda-recurring',
          service,
          fdaId,
          servicePath,
        ),
      );
      consistencyRefreshJob.priority('high');
      consistencyRefreshJob.repeatEvery(consistencyRefreshInterval, {
        skipImmediate: true,
      });
      await consistencyRefreshJob.save();
    }

    // 3. Clean partition job if applicable (remove all data older than windowSize)
    if (windowSize) {
      const cleanPartitionJob = agenda.create('clean-partition-recurring', {
        fdaId,
        service,
        servicePath,
        windowSize,
        objStgConf,
      });

      cleanPartitionJob.unique(
        buildFDAJobFilter(
          'clean-partition-recurring',
          service,
          fdaId,
          servicePath,
        ),
      );
      cleanPartitionJob.repeatEvery(refreshInterval, { skipImmediate: true });
      await cleanPartitionJob.save();
    }
  }
}

async function createDefaultDAIfNeeded({
  cached,
  defaultDataAccessEnabled,
  service,
  fdaId,
  normalizedServicePath,
  timeColumn,
  objStgConf,
  normalizedVisibility,
  sourceSchema,
}) {
  if (!cached || !defaultDataAccessEnabled) {
    return;
  }

  try {
    const defaultDA = await buildDefaultDataAccessDefinition(
      service,
      fdaId,
      normalizedServicePath,
      timeColumn,
      objStgConf,
      sourceSchema,
    );

    await createDA(
      service,
      fdaId,
      DEFAULT_DATA_ACCESS_ID,
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      defaultDA.query,
      defaultDA.params,
      normalizedVisibility,
      normalizedServicePath,
      defaultDA.timeRange,
    );
  } catch (err) {
    await rollbackFDAProvisioning(service, fdaId, normalizedServicePath);
    throw new FDAError(
      500,
      'DefaultDataAccessCreationError',
      `Failed to create default Data Access for FDA ${fdaId}: ${err.message}`,
    );
  }
}

export async function uploadFDA({
  fdaId,
  tempFilePath,
  originalname,
  mimetype,
  service,
  visibility,
  servicePath,
  description = '',
  timeColumn,
  objStgConf = {},
  cached = true,
  defaultDataAccessEnabled = config.defaultDataAccess?.enabled ?? true,
  maxDownloads,
  expirationDate,
  validityPeriod,
}) {
  const downloadPolicy = normalizeDownloadPolicy({
    maxDownloads,
    expirationDate,
    validityPeriod,
  });
  const normalizedVisibility = normalizeVisibility(visibility);
  const normalizedServicePath = normalizeServicePath(servicePath);

  logger.debug({ fdaId }, 'Starting upload FDA');

  const refreshPolicy = { type: 'none' };
  validateUploadOptions(timeColumn, objStgConf);
  validateScheduledOptions(refreshPolicy, objStgConf);
  await createFDAMongo({
    fdaId,
    query: null,
    service,
    visibility: normalizedVisibility,
    servicePath: normalizedServicePath,
    description,
    refreshPolicy,
    timeColumn,
    objStgConf,
    cached,
    datasourceId: null,
    validationMode: FDA_VALIDATION_MODE_STRICT,
    schema: null,
    downloadPolicy,
  });

  logger.debug({ fdaId }, 'FDA record created');
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const bucketName = getBucketNameFromService(service);
  const uploadKey = `${getUploadTmpPath(fdaId, normalizedServicePath)}/${randomUUID()}${extname(originalname ?? '')}`;

  try {
    await uploadFileToObjectStorage(
      s3Client,
      bucketName,
      uploadKey,
      tempFilePath,
    );
    logger.debug(
      { fdaId, uploadKey },
      'Uploaded file stored in object storage',
    );

    const agenda = getAgenda();
    await agenda.now('upload-fda', {
      fdaId,
      service,
      servicePath: normalizedServicePath,
      visibility: normalizedVisibility,
      uploadKey,
      originalname,
      mimetype,
      description,
      timeColumn,
      objStgConf,
      cached,
      defaultDataAccessEnabled,
    });
  } catch (error) {
    await rollbackUploadFDA(
      s3Client,
      bucketName,
      uploadKey,
      service,
      fdaId,
      normalizedServicePath,
    );
    throw error;
  }

  return { id: fdaId, status: 'pending' };
}

async function rollbackUploadFDA(
  s3Client,
  bucketName,
  uploadKey,
  service,
  fdaId,
  servicePath,
) {
  const [fileCleanup, fdaCleanup] = await Promise.allSettled([
    dropFile(s3Client, bucketName, uploadKey),
    rollbackFDAProvisioning(service, fdaId, servicePath),
  ]);

  if (fileCleanup.status === 'rejected') {
    logger.warn(
      { err: fileCleanup.reason, fdaId, uploadKey },
      'Could not remove the uploaded file of a failed upload',
    );
  }
  if (fdaCleanup.status === 'rejected') {
    logger.warn(
      { err: fdaCleanup.reason, fdaId },
      'Could not remove the FDA of a failed upload',
    );
  }
}

async function readUploadedFile({
  s3Client,
  bucketName,
  uploadKey,
  tempFilePath,
  fdaId,
}) {
  if (uploadKey) {
    return await getObjectBuffer(s3Client, bucketName, uploadKey);
  }

  const fileBuffer = fs.readFileSync(tempFilePath);
  try {
    fs.unlinkSync(tempFilePath);
  } catch (error) {
    logger.warn(
      { fdaId, tempFilePath, error: error.message },
      'Failed to delete temp file immediately',
    );
  }
  return fileBuffer;
}

export async function processUploadFDAJob({
  fdaId,
  service,
  servicePath, // already normalized
  visibility,
  uploadKey,
  tempFilePath,
  originalname,
  mimetype,
  timeColumn,
  objStgConf,
  cached,
  defaultDataAccessEnabled,
}) {
  const startedAt = Date.now();
  const s3Client = getS3Client(
    `${config.objstg.protocol}://${config.objstg.endpoint}`,
    config.objstg.usr,
    config.objstg.pass,
  );
  const bucketName = getBucketNameFromService(service);
  let tempKey;
  let conn;

  try {
    const fileBuffer = await readUploadedFile({
      s3Client,
      bucketName,
      uploadKey,
      tempFilePath,
      fdaId,
    });

    const parsed = parseUploadedFile(fileBuffer, mimetype, originalname);
    const { headers, csvContent } = parsed;
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'fetching',
      progress: 20,
    });

    if (timeColumn) {
      if (!headers.includes(timeColumn)) {
        throw new FDAError(
          400,
          'InvalidTimeColumn',
          `Column "${timeColumn}" not found in the uploaded file`,
        );
      }
    }

    const storagePath = getFDAStoragePath(fdaId, servicePath);
    tempKey = `tmp/${fdaId}_${Date.now()}`;

    logger.debug({ fdaId, tempKey }, 'Uploading temporary CSV to MinIO');
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'fetching',
      progress: 40,
    });
    await uploadCsvContentToObjectStorage(
      s3Client,
      bucketName,
      tempKey,
      csvContent,
    );

    logger.debug({ fdaId }, 'Converting upload file to Parquet');
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'transforming',
      progress: 30,
    });
    const originPath = `${bucketName}/${tempKey}.csv`;
    const resultPath = `${bucketName}/${storagePath}.parquet`;
    conn = await getDBConnection();

    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'transforming',
      progress: 60,
    });
    try {
      await toParquet(
        conn,
        originPath,
        resultPath,
        timeColumn,
        objStgConf.partition,
        objStgConf.compression,
      );
    } catch (e) {
      if (e instanceof FDAError) {
        throw e;
      }
      throw new FDAError(500, 'UploadError', e.message);
    } finally {
      await releaseDBConnection(conn);
    }

    await dropFile(s3Client, bucketName, `${tempKey}.csv`);

    logger.debug({ fdaId }, 'Creating default DataAccess');
    if (defaultDataAccessEnabled && cached) {
      const daDefinition = await buildDefaultDataAccessDefinition(
        service,
        fdaId,
        servicePath,
        timeColumn,
        objStgConf,
      );
      await createDA(
        service,
        fdaId,
        DEFAULT_DATA_ACCESS_ID,
        'Default Data Access for uploaded data',
        daDefinition.query,
        daDefinition.params,
        visibility,
        servicePath,
        daDefinition.timeRange,
      );
    }

    await refreshFDASchemaFromStorage(service, fdaId, servicePath, objStgConf);
    await measureFDAStorageSafely(service, fdaId, servicePath);

    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'completed',
      progress: 100,
      lastRefresh: {
        durationMs: Date.now() - startedAt,
        bytesFetched: fileBuffer.length,
      },
    });

    logger.info({ fdaId }, 'Upload FDA completed successfully');
  } catch (error) {
    const err = storageQuotaErrorFor(error, bucketName) ?? error;
    logger.error({ err, fdaId }, 'Upload FDA failed');
    await updateFDAStatus({
      service,
      fdaId,
      servicePath,
      status: 'failed',
      progress: 0,
      error: err.message,
    });
    if (tempKey) {
      await dropFile(s3Client, bucketName, `${tempKey}.csv`).catch(() => {});
    }
    throw err;
  } finally {
    if (uploadKey) {
      await dropFile(s3Client, bucketName, uploadKey).catch((error) =>
        logger.warn(
          { err: error, fdaId, uploadKey },
          'Could not remove the uploaded file from object storage',
        ),
      );
    }
  }
}
