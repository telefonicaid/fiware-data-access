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

import pg from 'pg';
import { promisify } from 'node:util';
import { to as copyTo } from 'pg-copy-streams';
import Cursor from 'pg-cursor';
import { Upload } from '@aws-sdk/lib-storage';
import { pipeline } from 'node:stream/promises';
import { Transform } from 'node:stream';
import { config } from '../fdaConfig.js';
import { FDAError, storageQuotaErrorFor } from '../fdaError.js';
import { getBasicLogger } from './logger.js';
import { stripTrailingSemicolons } from './utils.js';

const { Client, Pool } = pg;
pg.types.setTypeParser(pg.types.builtins.INT8, (value) =>
  value === null ? null : BigInt(value),
);
const logger = getBasicLogger();
const pools = new Map();
const PG_KEEPALIVE_INITIAL_DELAY_MS = 60 * 1000;

function getLockTimeoutConfig() {
  const lockTimeoutMs = Number(config.pg.lockTimeoutMs);
  return lockTimeoutMs > 0 ? { lock_timeout: lockTimeoutMs } : {};
}

function getPoolKey(username, password, host, port, database) {
  return JSON.stringify({ username, password, host, port, database });
}

function clearPoolIdleTimer(entry) {
  if (!entry?.idleTimer) {
    return;
  }

  clearTimeout(entry.idleTimer);
  entry.idleTimer = null;
}

function schedulePoolIdleClose(key) {
  const timeoutMs = Number(config.pg.pool.databaseIdleTimeoutMillis);
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return;
  }

  const entry = pools.get(key);
  if (!entry) {
    return;
  }

  clearPoolIdleTimer(entry);

  entry.idleTimer = setTimeout(async () => {
    const current = pools.get(key);
    if (!current) {
      return;
    }

    const { pool } = current;
    const allIdle =
      pool.totalCount === pool.idleCount && pool.waitingCount === 0;

    if (!allIdle) {
      // Keep checking while there is active or queued work.
      schedulePoolIdleClose(key);
      return;
    }

    pools.delete(key);
    clearPoolIdleTimer(current);
    await pool.end().catch(() => {});
  }, timeoutMs);
}

export function getPgPool(username, password, host, port, database) {
  const key = getPoolKey(username, password, host, port, database);

  if (pools.has(key)) {
    const existing = pools.get(key);
    clearPoolIdleTimer(existing);
    return existing.pool;
  }

  const pool = new Pool({
    user: username,
    password,
    host,
    port,
    database,
    application_name: 'fda',
    max: config.pg.pool.max,
    min: 0,
    idleTimeoutMillis: config.pg.pool.idleTimeoutMillis,
    connectionTimeoutMillis: config.pg.pool.connectionTimeoutMillis,
    keepAlive: true,
    keepAliveInitialDelayMillis: PG_KEEPALIVE_INITIAL_DELAY_MS,
    ...getLockTimeoutConfig(),
  });

  pool.on('error', (err) => {
    logger.error({ err, database }, 'PostgreSQL pool error');
  });

  pool.on('connect', (client) => {
    client.on('error', (err) => {
      logger.warn({ err, database }, 'PostgreSQL connection error');
    });
  });

  pools.set(key, { pool, idleTimer: null });
  return pool;
}

function releasePgClient(key, pgClient, discard = false) {
  if (!pgClient || typeof pgClient.release !== 'function') {
    return;
  }

  try {
    pgClient.release(discard);
    schedulePoolIdleClose(key);
  } catch {
    // Ignore release errors to avoid masking the original operation error.
  }
}

export function getDuckDBTypeFromPostgresField(field) {
  const typeId = field?.dataTypeID;

  switch (typeId) {
    case pg.types.builtins.BOOL:
      return 'BOOLEAN';
    case pg.types.builtins.INT2:
      return 'SMALLINT';
    case pg.types.builtins.INT4:
      return 'INTEGER';
    case pg.types.builtins.INT8:
      return 'BIGINT';
    case pg.types.builtins.FLOAT4:
      return 'REAL';
    case pg.types.builtins.FLOAT8:
      return 'DOUBLE';
    case pg.types.builtins.NUMERIC:
      return 'DOUBLE';
    case pg.types.builtins.DATE:
      return 'DATE';
    case pg.types.builtins.TIME:
    case pg.types.builtins.TIMETZ:
      return 'TIME';
    case pg.types.builtins.TIMESTAMP:
      return 'TIMESTAMP';
    case pg.types.builtins.TIMESTAMPTZ:
      return 'TIMESTAMPTZ';
    case pg.types.builtins.JSON:
    case pg.types.builtins.JSONB:
      return 'JSON';
    case pg.types.builtins.UUID:
      return 'UUID';
    case pg.types.builtins.BYTEA:
      return 'BLOB';
    default:
      return 'VARCHAR';
  }
}

function buildPostgresSchemaInfo(result) {
  const fields = Array.isArray(result?.fields)
    ? result.fields
        .map((field) => {
          const name = field?.name;
          if (typeof name !== 'string' || name.length === 0) {
            return null;
          }

          return {
            name,
            postgresTypeId: field?.dataTypeID ?? null,
            duckdbType: getDuckDBTypeFromPostgresField(field),
          };
        })
        .filter(Boolean)
    : [];

  return {
    columns: fields.map((field) => field.name),
    fields,
  };
}

export async function closePgPools() {
  const closePromises = [];

  for (const entry of pools.values()) {
    clearPoolIdleTimer(entry);
    closePromises.push(entry.pool.end().catch(() => {}));
  }

  await Promise.all(closePromises);
  pools.clear();
}

export function getPgClient(username, password, host, port, database) {
  return new Client({
    user: username,
    password,
    host,
    port,
    database,
    application_name: 'fda',
    ...getLockTimeoutConfig(),
  });
}

export async function uploadTable(
  s3Client,
  bucket,
  pgCredentials,
  query,
  path,
) {
  const { username, password, host, port, database } = pgCredentials;
  logger.debug({ bucket, database, query, path }, '[DEBUG]: uploadTable');
  const key = getPoolKey(username, password, host, port, database);
  const pgPool = getPgPool(username, password, host, port, database);
  const pgClient = await pgPool.connect();

  const baseQuery = `COPY (${query}) TO STDOUT WITH CSV HEADER`;
  const pgStream = pgClient.query(copyTo(baseQuery));

  // PassThrough to enforce backpressure and limit in-flight buffers
  let bytesFetched = 0;
  const passThrough = new Transform({
    highWaterMark: 64 * 1024,
    transform(chunk, encoding, callback) {
      bytesFetched += chunk.length;
      callback(null, chunk);
    },
  });

  const partSizeMB = Number(config.fileUpload?.partSizeMB) || 10;
  const queueSize = Number(config.fileUpload?.queueSize) || 1;

  const upload = new Upload({
    client: s3Client,
    params: {
      Bucket: bucket,
      Key: `${path}.csv`,
      Body: passThrough,
    },
    partSize: partSizeMB * 1024 * 1024,
    queueSize,
  });

  upload.on('httpUploadProgress', (progress) => {
    logger.info(progress, 'Uploading table');
  });

  let uploadDone;
  let failed = false;
  try {
    // Run pipeline (pgStream -> passThrough) and upload concurrently.
    uploadDone = upload.done();
    await Promise.all([pipeline(pgStream, passThrough), uploadDone]);

    logger.debug('Upload completed successfully');
    return bytesFetched;
  } catch (e) {
    failed = true;
    // Ensure PG stream is closed
    try {
      pgStream.destroy(e);
    } catch {
      // ignore
    }

    passThrough.destroy();
    const uploadError = await uploadDone?.then(
      () => undefined,
      (err) => err,
    );
    throw (
      storageQuotaErrorFor(uploadError, bucket) ??
      storageQuotaErrorFor(e, bucket) ??
      new FDAError(
        503,
        'UploadError',
        `Error uploading FDA to object storage: ${e.message}`,
      )
    );
  } finally {
    try {
      passThrough.destroy();
    } catch {
      // Ignore
    }
    releasePgClient(key, pgClient, failed);
  }
}

export async function runPgQuery(pgCredentials, text, values) {
  const { username, password, host, port, database } = pgCredentials;
  const key = getPoolKey(username, password, host, port, database);
  const pgPool = getPgPool(username, password, host, port, database);

  const pgClient = await pgPool.connect();

  try {
    const result = await pgClient.query(text, values);
    return result.rows;
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }

    throw new FDAError(
      500,
      'PostgresServerError',
      `Error running fresh query: ${e.message}`,
    );
  } finally {
    releasePgClient(key, pgClient);
  }
}

const TEMPORAL_TYPES = new Set([
  'TIMESTAMP',
  'TIMESTAMPTZ',
  'DATE',
  'TIME',
  'TIMESTAMP WITHOUT TIME ZONE',
  'TIMESTAMP WITH TIME ZONE',
]);

export async function validatePostgresQuery(
  pgCredentials,
  query,
  { timeColumn, returnColumns = false } = {},
) {
  const { username, password, host, port, database } = pgCredentials;
  const key = getPoolKey(username, password, host, port, database);
  const pgPool = getPgPool(username, password, host, port, database);

  // Built before connecting, so a throw here cannot leak the client
  const normalizedQuery = stripTrailingSemicolons(query.trim());
  const validationQuery = `SELECT * FROM (${normalizedQuery}) AS fda_validation LIMIT 0`;

  const pgClient = await pgPool.connect();

  try {
    const result = await pgClient.query(validationQuery);
    const schemaInfo = buildPostgresSchemaInfo(result);
    const { fields } = schemaInfo;

    if (typeof timeColumn === 'string' && timeColumn.length > 0) {
      const columnInfo = fields.find(
        (field) => field.name.toLowerCase() === timeColumn.toLowerCase(),
      );

      if (!columnInfo) {
        throw new FDAError(
          400,
          'InvalidParam',
          `Time column "${timeColumn}" is not present in the SELECT clause of the FDA query. `,
        );
      }

      if (!TEMPORAL_TYPES.has(columnInfo.duckdbType.toUpperCase())) {
        throw new FDAError(
          400,
          'InvalidParam',
          `Time column "${timeColumn}" must be of a temporal type (TIMESTAMP, TIMESTAMPTZ, DATE or TIME). ` +
            `Got "${columnInfo.duckdbType}" instead.`,
        );
      }
    }

    return returnColumns ? schemaInfo : null;
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }

    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid Postgres FDA query: ${e.message}`,
    );
  } finally {
    releasePgClient(key, pgClient);
  }
}

const SQL_DUMP_SESSION_SETUP =
  "BEGIN; SET LOCAL datestyle = 'ISO, YMD'; " +
  "SET LOCAL intervalstyle = 'postgres'; SET LOCAL extra_float_digits = 3";

const SQL_DUMP_COLUMN_TYPES_QUERY =
  'SELECT format_type(coalesce(a.atttypid, t.oid), coalesce(a.atttypmod, t.typmod)) AS type ' +
  'FROM unnest($1::oid[], $2::int[], $3::oid[], $4::int[]) ' +
  'WITH ORDINALITY AS t(oid, typmod, relid, attnum, ord) ' +
  'LEFT JOIN pg_attribute a ON a.attrelid = t.relid AND a.attnum = t.attnum ' +
  'ORDER BY t.ord';

const SQL_DUMP_CURSOR_CONFIG = {
  rowMode: 'array',
  types: { getTypeParser: () => (value) => value },
};

async function describePgQueryColumns(pgClient, text, values) {
  const { fields } = await pgClient.query({
    text: `SELECT * FROM (${text}) AS fda_sql_dump LIMIT 0`,
    values,
    rowMode: 'array',
  });

  if (fields.length === 0) {
    return [];
  }

  const { rows } = await pgClient.query(SQL_DUMP_COLUMN_TYPES_QUERY, [
    fields.map((field) => field.dataTypeID),
    fields.map((field) => field.dataTypeModifier),
    fields.map((field) => field.tableID),
    fields.map((field) => field.columnID),
  ]);

  return fields.map((field, index) => ({
    name: field.name,
    type: rows[index].type,
  }));
}

export async function createPgCursorReader(
  pgCredentials,
  text,
  values,
  batchSize,
  { sqlDump = false } = {},
) {
  const { username, password, host, port, database } = pgCredentials;
  const key = getPoolKey(username, password, host, port, database);
  const pgPool = getPgPool(username, password, host, port, database);

  let pgClient;
  let cursor;
  let inTransaction = false;
  let cleaned = false;

  const close = async () => {
    if (cleaned) {
      return;
    }

    cleaned = true;

    let discard = cursor?.state === 'error';

    try {
      if (cursor && !discard) {
        const closeCursor = promisify(cursor.close.bind(cursor));
        await closeCursor().catch(() => {});
      }
      if (inTransaction && !discard) {
        await pgClient.query('ROLLBACK').catch(() => {
          discard = true;
        });
      }
    } finally {
      releasePgClient(key, pgClient, discard);
    }
  };

  try {
    pgClient = await pgPool.connect();
    let columns = null;
    if (sqlDump) {
      inTransaction = true;
      await pgClient.query(SQL_DUMP_SESSION_SETUP);
      columns = await describePgQueryColumns(pgClient, text, values);
    }
    cursor = pgClient.query(
      sqlDump
        ? new Cursor(text, values, SQL_DUMP_CURSOR_CONFIG)
        : new Cursor(text, values),
    );
    const readCursor = promisify(cursor.read.bind(cursor));

    return {
      columns,
      readNextChunk: () => readCursor(batchSize),
      close,
    };
  } catch (e) {
    await close();

    if (e instanceof FDAError) {
      throw e;
    }

    throw new FDAError(
      500,
      'PostgresServerError',
      `Error streaming fresh query: ${e.message}`,
    );
  }
}

export async function validatePostgresDatasourceConnection(dsConfig) {
  try {
    await runPgQuery(dsConfig, 'SELECT 1', []);
  } catch (error) {
    throw new FDAError(
      400,
      'InvalidDatasourceConnection',
      `Could not connect to datasource: ${error.message}`,
    );
  }
}
