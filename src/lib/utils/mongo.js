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

import { MongoClient } from 'mongodb';
import { config } from '../fdaConfig.js';
import { FDAError } from '../fdaError.js';
import { getBasicLogger } from './logger.js';
import {
  DEFAULT_DATASOURCE_ID,
  ALLOWED_MONGO_AGGREGATION_STAGES,
  NESTED_SUBPIPELINE_MONGO_STAGES,
  FDA_REFRESH_IN_PROGRESS_STATUSES,
  FETCH_LOCK_LEASE_MS,
} from '../constants.js';
import { getMongoDeclaredColumns } from './mongoQuery.js';
import { USAGE_SUM_FIELDS } from './usage.js';

const uri = config.mongo.uri;
const client = new MongoClient(uri);
const logger = getBasicLogger();
let isConnected = false;
const MONGO_CONNECTION_TIMEOUT_MS = 5000;
const DEFAULT_MONGO_CURSOR_CHUNK_SIZE = 1000;
export const ACCESS_FLUSH_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

async function getDb() {
  if (!isConnected) {
    try {
      await client.connect();
    } catch (e) {
      throw new FDAError(
        503,
        'MongoConnectionError',
        `Error connecting to MongoDB: ${e}`,
      );
    }
    isConnected = true;
  }

  const db = client.db();
  logger.debug('MongoDB connection to db %s', db.databaseName);
  return db;
}

async function getCollection() {
  const db = await getDb();
  return db.collection('fdas');
}

async function getDatasourcesCollection() {
  const db = await getDb();
  return db.collection('datasources');
}

function getNestedMongoValue(doc, fieldPath) {
  return fieldPath.split('.').reduce((current, segment) => {
    if (current === null || current === undefined) {
      return undefined;
    }

    return current[segment];
  }, doc);
}

export async function createIndex() {
  const fdasCollection = await getCollection();
  await fdasCollection.createIndex(
    { service: 1, servicePath: 1, fdaId: 1 },
    { unique: true },
  );

  const datasourcesCollection = await getDatasourcesCollection();
  await datasourcesCollection.createIndex(
    { service: 1, datasourceId: 1 },
    { unique: true },
  );
}

export async function createDatasource(service, datasourceId, type, dsConfig) {
  logger.debug({ datasourceId, type }, '[DEBUG]: createDatasource');
  const collection = await getDatasourcesCollection();
  try {
    await collection.insertOne({
      service,
      datasourceId,
      type,
      config: dsConfig,
    });
  } catch (e) {
    if (e.code === 11000) {
      throw new FDAError(
        409,
        'DuplicatedKey',
        `Datasource ${datasourceId} already exists for service ${service}`,
      );
    }
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error creating datasource ${datasourceId} for service ${service}: ${e}`,
    );
  }
}

export async function validateMongoDatasourceConnection(dsConfig) {
  const uri = dsConfig?.uri;
  const database = dsConfig?.database;

  if (!uri || !database) {
    throw new FDAError(
      400,
      'InvalidDatasourceConnection',
      'Mongo datasource config must include uri and database',
    );
  }

  const validationClient = new MongoClient(uri, {
    serverSelectionTimeoutMS: MONGO_CONNECTION_TIMEOUT_MS,
  });

  try {
    await validationClient.db(database).command({ ping: 1 });
  } catch (error) {
    throw new FDAError(
      400,
      'InvalidDatasourceConnection',
      `Could not connect to datasource: ${error.message}`,
    );
  } finally {
    await validationClient.close().catch(() => {});
  }
}

export function assertAllowedMongoAggregationStage(stage) {
  if (!stage || typeof stage !== 'object' || Array.isArray(stage)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA aggregation stages must be JSON objects',
    );
  }

  const stageNames = Object.keys(stage);
  if (stageNames.length !== 1) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA aggregation stages must define a single operator',
    );
  }

  const stageName = stageNames[0];
  if (!ALLOWED_MONGO_AGGREGATION_STAGES.has(stageName)) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      `Mongo FDA aggregation stage ${stageName} is not allowed`,
    );
  }

  if (NESTED_SUBPIPELINE_MONGO_STAGES.has(stageName)) {
    for (const subPipeline of Object.values(stage[stageName] ?? {})) {
      if (!Array.isArray(subPipeline)) {
        continue;
      }
      for (const nestedStage of subPipeline) {
        assertAllowedMongoAggregationStage(nestedStage);
      }
    }
  }
}

function validateMongoCursorQuery(filter, aggregation) {
  const hasFilter = filter !== undefined;
  const hasAggregation = aggregation !== undefined;

  if (
    filter !== undefined &&
    (filter === null || typeof filter !== 'object' || Array.isArray(filter))
  ) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA filter must be a JSON object',
    );
  }

  if (
    hasAggregation &&
    (!Array.isArray(aggregation) || aggregation.length === 0)
  ) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo FDA aggregation must be a non-empty array',
    );
  }

  if (hasAggregation) {
    for (const stage of aggregation) {
      assertAllowedMongoAggregationStage(stage);
    }
  }

  if (hasFilter === hasAggregation) {
    throw new FDAError(
      400,
      'InvalidMongoFDAContract',
      'Mongo query must define either filter or aggregation',
    );
  }
}

function getMongoColumnsFromDocument(doc, { includeId = false } = {}) {
  return Object.keys(doc).filter((column) => includeId || column !== '_id');
}

function mapMongoRow(doc, columns) {
  const mappedRow = {};

  for (const column of columns) {
    mappedRow[column] = getNestedMongoValue(doc, column);
  }

  return mappedRow;
}

async function initializeMongoCursorReader(
  cursor,
  declaredColumns,
  { includeId = false } = {},
) {
  if (Array.isArray(declaredColumns) && declaredColumns.length > 0) {
    return {
      columns: declaredColumns,
      bufferedRows: [],
    };
  }

  const firstRow = await cursor.next();
  if (!firstRow) {
    return {
      columns: [],
      bufferedRows: [],
    };
  }

  const columns = getMongoColumnsFromDocument(firstRow, { includeId });
  return {
    columns,
    bufferedRows: [mapMongoRow(firstRow, columns)],
  };
}

function createMongoReaderHandlers({
  cursor,
  client,
  collection,
  columns,
  bufferedRows,
  chunkSize,
}) {
  let closed = false;

  const close = async () => {
    if (closed) {
      return;
    }

    closed = true;
    await cursor.close().catch(() => {});
    await client.close().catch(() => {});
  };

  const readNextChunk = async () => {
    if (closed) {
      return [];
    }

    if (bufferedRows.length > 0) {
      const firstChunk = bufferedRows;
      bufferedRows = [];
      return firstChunk;
    }

    const rows = [];

    try {
      for (let index = 0; index < chunkSize; index++) {
        const nextRow = await cursor.next();

        if (!nextRow) {
          break;
        }

        rows.push(mapMongoRow(nextRow, columns));
      }

      if (rows.length === 0) {
        await close();
      }

      return rows;
    } catch (error) {
      await close();
      throw new FDAError(
        500,
        'MongoDBServerError',
        `Error reading datasource collection ${collection}: ${error.message}`,
      );
    }
  };

  return { columns, readNextChunk, close };
}

export async function createMongoCursorReader(
  dsConfig,
  query,
  { limit, chunkSize = DEFAULT_MONGO_CURSOR_CHUNK_SIZE } = {},
) {
  const { collection, filter, projection, aggregation } = query;
  const client = new MongoClient(dsConfig.uri, {
    serverSelectionTimeoutMS: MONGO_CONNECTION_TIMEOUT_MS,
  });

  try {
    await client.connect();
    validateMongoCursorQuery(filter, aggregation);

    const isAggregationQuery = Array.isArray(aggregation);

    const cursor = isAggregationQuery
      ? client
          .db(dsConfig.database)
          .collection(collection)
          .aggregate([
            ...aggregation,
            ...(Number.isFinite(limit) && limit > 0 ? [{ $limit: limit }] : []),
          ])
      : client
          .db(dsConfig.database)
          .collection(collection)
          .find(filter ?? {}, {
            ...(projection ? { projection } : {}),
            ...(Number.isFinite(limit) && limit > 0 ? { limit } : {}),
          });

    const { columns, bufferedRows } = await initializeMongoCursorReader(
      cursor,
      getMongoDeclaredColumns(query),
      { includeId: isAggregationQuery },
    );

    return createMongoReaderHandlers({
      cursor,
      client,
      collection,
      columns,
      bufferedRows,
      chunkSize,
    });
  } catch (error) {
    await client.close().catch(() => {});

    if (error instanceof FDAError) {
      throw error;
    }

    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error reading datasource collection ${collection}: ${error.message}`,
    );
  }
}

export async function runMongoQuery(dsConfig, query) {
  const reader = await createMongoCursorReader(dsConfig, query);
  const rows = [];

  try {
    for (
      let chunk = await reader.readNextChunk();
      chunk.length > 0;
      chunk = await reader.readNextChunk()
    ) {
      rows.push(...chunk);
    }

    return rows;
  } finally {
    await reader.close();
  }
}

export async function validateMongoQuery(dsConfig, query) {
  const reader = await createMongoCursorReader(dsConfig, query, { limit: 1 });

  try {
    await reader.readNextChunk();
  } finally {
    await reader.close();
  }
}

export async function retrieveDatasources(service) {
  logger.debug('[DEBUG]: retrieveDatasources');
  const collection = await getDatasourcesCollection();
  try {
    return await collection
      .find({ service }, { projection: { _id: 0, service: 0 } })
      .toArray();
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving datasources for service ${service}: ${e.message}`,
    );
  }
}

export async function retrieveDatasource(service, datasourceId) {
  logger.debug({ datasourceId }, '[DEBUG]: retrieveDatasource');
  const collection = await getDatasourcesCollection();
  try {
    return await collection.findOne(
      { service, datasourceId },
      { projection: { _id: 0, service: 0 } },
    );
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving datasource ${datasourceId} for service ${service}: ${e}`,
    );
  }
}

export async function updateDatasource(service, datasourceId, type, dsConfig) {
  logger.debug({ datasourceId, type }, '[DEBUG]: updateDatasource');
  const collection = await getDatasourcesCollection();
  try {
    const setFields = {};
    if (type !== undefined) {
      setFields.type = type;
    }
    if (dsConfig !== undefined) {
      setFields.config = dsConfig;
    }

    if (Object.keys(setFields).length === 0) {
      return;
    }

    const result = await collection.updateOne(
      { service, datasourceId },
      { $set: setFields },
    );

    if (result.matchedCount === 0) {
      throw new FDAError(
        404,
        'DatasourceNotFound',
        `Datasource ${datasourceId} not found for service ${service}`,
      );
    }
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error updating datasource ${datasourceId} for service ${service}: ${e}`,
    );
  }
}

export async function removeDatasource(service, datasourceId) {
  logger.debug({ datasourceId }, '[DEBUG]: removeDatasource');
  const collection = await getDatasourcesCollection();
  try {
    const result = await collection.deleteOne({ service, datasourceId });
    if (result.deletedCount === 0) {
      throw new FDAError(
        404,
        'DatasourceNotFound',
        `Datasource ${datasourceId} not found for service ${service}`,
      );
    }
  } catch (e) {
    if (e instanceof FDAError) {
      throw e;
    }
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error removing datasource ${datasourceId} for service ${service}: ${e}`,
    );
  }
}

export async function countFDAsUsingDatasource(service, datasourceId) {
  const collection = await getCollection();
  const datasourceFilter =
    datasourceId === DEFAULT_DATASOURCE_ID
      ? {
          $or: [
            { datasourceId: DEFAULT_DATASOURCE_ID },
            { datasourceId: { $exists: false } },
          ],
        }
      : { datasourceId };

  try {
    return await collection.countDocuments({ service, ...datasourceFilter });
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error checking datasource usage for ${datasourceId} in service ${service}: ${e}`,
    );
  }
}

export async function disconnectClient() {
  await client.close();
  logger.debug('MongoDB connection closed');
}

export async function createFDAMongo({
  fdaId,
  query,
  service,
  visibility,
  servicePath,
  description,
  refreshPolicy,
  timeColumn,
  objStgConf,
  cached = true,
  datasourceId = DEFAULT_DATASOURCE_ID,
  validationMode = 'strict',
  schema = null,
  downloadPolicy = null,
  lazy = false,
}) {
  logger.debug({ fdaId, description }, '[DEBUG]: createFDA');
  const fdasCollection = await getCollection();
  const initialStatus = resolveInitialStatus(cached, lazy);
  const initialProgress = cached ? 0 : 100;
  const createdAt = new Date();
  try {
    // As there is a unique index on (service, servicePath, fdaId), this throws an error when the same scoped FDA already exists.
    await fdasCollection.insertOne({
      fdaId,
      createdAt,
      query,
      das: {},
      access: { count: 0, sinceLastFetch: 0, lastAccessAt: null },
      service,
      visibility,
      status: initialStatus,
      progress: initialProgress,
      initFetch: null,
      lastFetch: null,
      refreshPolicy: refreshPolicy ?? { type: 'none' },
      ...(servicePath && { servicePath }),
      ...(description && { description }),
      timeColumn,
      objStgConf,
      cached,
      datasourceId,
      validationMode,
      ...(schema && { schema }),
      ...(downloadPolicy && { downloadPolicy, downloadsUsed: 0 }),
      ...(lazy && { lazy }),
    });
  } catch (e) {
    if (e.code === 11000) {
      throw new FDAError(
        409,
        'DuplicatedKey',
        `FDA with id ${fdaId}, service ${service} and servicePath ${servicePath} already exists: ${e}`,
      );
    } else {
      throw new FDAError(
        500,
        'MongoDBServerError',
        `Error creating fda ${fdaId} in service ${service}: ${e}`,
      );
    }
  }
}

function resolveInitialStatus(cached, lazy) {
  if (!cached) {
    return 'completed';
  }

  return lazy ? 'idle' : 'fetching';
}

function buildDownloadScope(fda) {
  return {
    service: fda.service,
    servicePath: fda.servicePath ?? '/',
    fdaId: fda.fdaId,
    visibility: fda.visibility,
    ...(fda._id && { _id: fda._id }),
  };
}

export async function claimFDADownload(fda) {
  if (!fda.downloadPolicy) {
    return;
  }
  const collection = await getCollection();
  const scope = buildDownloadScope(fda);
  const expirationDate = { $ifNull: ['$downloadPolicy.expirationDate', null] };
  const maxDownloads = { $ifNull: ['$downloadPolicy.maxDownloads', null] };
  try {
    const claimed = await collection.findOneAndUpdate(
      {
        ...scope,
        $expr: {
          $and: [
            {
              $or: [
                { $eq: [expirationDate, null] },
                { $gt: [expirationDate, '$$NOW'] },
              ],
            },
            {
              $or: [
                { $eq: [maxDownloads, null] },
                { $lt: [{ $ifNull: ['$downloadsUsed', 0] }, maxDownloads] },
              ],
            },
          ],
        },
      },
      { $inc: { downloadsUsed: 1 } },
      { returnDocument: 'after' },
    );
    if (claimed) {
      return;
    }
    const [current] = await collection
      .aggregate([
        { $match: scope },
        {
          $project: {
            expired: {
              $and: [
                { $ne: [expirationDate, null] },
                { $lte: [expirationDate, '$$NOW'] },
              ],
            },
          },
        },
      ])
      .toArray();
    if (!current) {
      throw new FDAError(404, 'FDANotFound', 'FDA no longer exists');
    }
    if (current.expired) {
      throw new FDAError(
        410,
        'FDAExpired',
        'The FDA download validity period has expired',
      );
    }
    throw new FDAError(
      410,
      'DownloadLimitReached',
      'The FDA download limit has been reached',
    );
  } catch (error) {
    if (error instanceof FDAError) {
      throw error;
    }
    throw new FDAError(
      503,
      'DownloadAuthorizationUnavailable',
      'Cannot reserve an FDA download',
    );
  }
}

export async function releaseFDADownload(fda) {
  if (!fda.downloadPolicy) {
    return;
  }
  try {
    const collection = await getCollection();
    await collection.updateOne(
      { ...buildDownloadScope(fda), downloadsUsed: { $gt: 0 } },
      { $inc: { downloadsUsed: -1 } },
    );
  } catch (error) {
    logger.warn(
      { fdaId: fda.fdaId, service: fda.service, err: error },
      'Cannot release an FDA download after a failed query',
    );
  }
}

export async function updateFDAStatus({
  service,
  fdaId,
  servicePath,
  status,
  progress,
  error = null,
  lastRefresh,
  fetchLockOwner,
}) {
  const collection = await getCollection();
  const filter = {
    service,
    fdaId,
    servicePath,
    ...(fetchLockOwner && { 'fetchLock.owner': fetchLockOwner }),
  };
  const unsetLock = fetchLockOwner ? ['fetchLock'] : [];

  if (status === 'completed' && lastRefresh) {
    const result = await collection.updateOne(filter, [
      {
        $set: {
          status,
          progress,
          lastFetch: new Date(),
          lastFetchStartedAt: '$initFetch',
          lastRefresh: { $literal: lastRefresh },
          access: {
            $mergeObjects: [
              { count: 0, lastAccessAt: null },
              '$access',
              { sinceLastFetch: 0 },
            ],
          },
          das: {
            $arrayToObject: {
              $map: {
                input: { $objectToArray: { $ifNull: ['$das', {}] } },
                as: 'da',
                in: {
                  k: '$$da.k',
                  v: {
                    $mergeObjects: [
                      '$$da.v',
                      {
                        access: {
                          $mergeObjects: [
                            { count: 0, lastAccessAt: null },
                            '$$da.v.access',
                            { sinceLastFetch: 0 },
                          ],
                        },
                      },
                    ],
                  },
                },
              },
            },
          },
        },
      },
      { $unset: ['error', ...unsetLock] },
    ]);
    return result.matchedCount > 0;
  }

  const unset = Object.fromEntries(
    [...(status === 'completed' ? ['error'] : []), ...unsetLock].map(
      (field) => [field, ''],
    ),
  );
  const result = await collection.updateOne(filter, {
    $set: {
      progress,
      ...(status !== undefined && { status }),
      ...(status === 'fetching' && { initFetch: new Date() }),
      ...(status === 'completed' && { lastFetch: new Date() }),
      ...(status === 'failed' && { failedAt: new Date() }),
      ...(error && { error }),
    },
    ...(Object.keys(unset).length > 0 && { $unset: unset }),
  });
  return result.matchedCount > 0;
}

export async function updateFDASchema(service, fdaId, servicePath, schema) {
  const collection = await getCollection();
  const hasSchema = Array.isArray(schema) && schema.length > 0;

  await collection.updateOne(
    { service, fdaId, servicePath },
    hasSchema ? { $set: { schema } } : { $unset: { schema: '' } },
  );
}

export async function claimFDAForFetch({ service, fdaId, servicePath, owner }) {
  const collection = await getCollection();
  const now = new Date();

  const result = await collection.updateOne(
    {
      service,
      fdaId,
      servicePath,
      status: { $ne: 'deleting' },
      $or: [{ fetchLock: null }, { 'fetchLock.expiresAt': { $lte: now } }],
    },
    {
      $set: {
        status: 'fetching',
        progress: 10,
        initFetch: now,
        fetchLock: {
          owner,
          expiresAt: new Date(now.getTime() + FETCH_LOCK_LEASE_MS),
        },
      },
    },
  );
  if (result.matchedCount > 0) {
    return true;
  }

  const fda = await collection.findOne(
    { service, fdaId, servicePath },
    { projection: { status: 1 } },
  );
  if (!fda || fda.status === 'deleting') {
    return false;
  }
  throw new FDAError(
    409,
    'FDABusy',
    `FDA ${fdaId} is already being refreshed by another job.`,
  );
}

export async function renewFetchLock({ service, fdaId, servicePath, owner }) {
  const collection = await getCollection();

  const result = await collection.updateOne(
    { service, fdaId, servicePath, 'fetchLock.owner': owner },
    {
      $set: {
        'fetchLock.expiresAt': new Date(Date.now() + FETCH_LOCK_LEASE_MS),
      },
    },
  );

  return result.matchedCount > 0;
}

export async function releaseFetchLock({ service, fdaId, servicePath, owner }) {
  const collection = await getCollection();

  await collection.updateOne(
    { service, fdaId, servicePath, 'fetchLock.owner': owner },
    { $unset: { fetchLock: '' } },
  );
}

export async function claimOnDemandRefresh({
  service,
  fdaId,
  servicePath,
  staleBefore,
  retryBefore,
  pendingBefore,
}) {
  const collection = await getCollection();

  return collection.findOneAndUpdate(
    {
      service,
      fdaId,
      servicePath,
      $and: [
        {
          $or: [
            {
              status: {
                $nin: [...FDA_REFRESH_IN_PROGRESS_STATUSES, 'deleting'],
              },
            },
            {
              status: 'pending',
              pendingSince: { $not: { $gte: pendingBefore } },
            },
          ],
        },
        {
          $or: [
            { lastFetch: null },
            ...(staleBefore ? [{ lastFetch: { $lt: staleBefore } }] : []),
          ],
        },
        {
          $or: [
            { status: { $ne: 'failed' } },
            { failedAt: null },
            { failedAt: { $lt: retryBefore } },
          ],
        },
      ],
    },
    { $set: { status: 'pending', progress: 0, pendingSince: new Date() } },
    { returnDocument: 'before' },
  );
}

export async function releaseOnDemandRefresh({
  service,
  fdaId,
  servicePath,
  status,
}) {
  const collection = await getCollection();

  await collection.updateOne(
    { service, fdaId, servicePath, status: 'pending' },
    { $set: { status } },
  );
}

export async function updateFDAStorage(service, fdaId, servicePath, storage) {
  const collection = await getCollection();

  await collection.updateOne(
    { service, fdaId, servicePath },
    { $set: { storage } },
  );
}

export async function claimFDAForDeletion(service, fdaId, servicePath) {
  const collection = await getCollection();

  return collection.findOneAndUpdate(
    {
      service,
      fdaId,
      servicePath,
      status: { $in: ['completed', 'failed', 'idle', 'deleting'] },
    },
    { $set: { status: 'deleting' } },
    { returnDocument: 'before' },
  );
}

export async function updateFDALastFetch(service, fdaId, servicePath) {
  const collection = await getCollection();
  await collection.updateOne(
    { service, fdaId, servicePath },
    { $set: { lastFetch: new Date() } },
  );
}

function buildAccessFlushes(trackerId, sequence) {
  return {
    $mergeObjects: [
      {
        $arrayToObject: {
          $filter: {
            input: { $objectToArray: { $ifNull: ['$_accessFlushes', {}] } },
            as: 'flush',
            cond: {
              $and: [
                { $eq: [{ $type: '$$flush.v' }, 'object'] },
                {
                  $gte: [
                    '$$flush.v.at',
                    { $subtract: ['$$NOW', ACCESS_FLUSH_RETENTION_MS] },
                  ],
                },
              ],
            },
          },
        },
      },
      { [trackerId]: { sequence: { $literal: sequence }, at: '$$NOW' } },
    ],
  };
}

function lastAppliedFlush(trackerId) {
  const flush = `$_accessFlushes.${trackerId}`;
  return {
    $ifNull: [{ $cond: [{ $isNumber: flush }, flush, `${flush}.sequence`] }, 0],
  };
}

export async function recordFDAAccesses(entries) {
  if (!entries?.length) {
    return;
  }

  const operations = [];
  for (const entry of entries) {
    const {
      service,
      servicePath,
      fdaId,
      count,
      lastAccessAt,
      das,
      trackerId,
      sequence,
      lastFetch,
    } = entry;
    const sameRefresh = {
      $eq: [{ $ifNull: ['$lastFetch', null] }, { $literal: lastFetch ?? null }],
    };
    const incrementAccess = (path, delta, timestamp) => ({
      $mergeObjects: [
        path,
        {
          count: { $add: [{ $ifNull: [`${path}.count`, 0] }, delta] },
          sinceLastFetch: {
            $add: [
              { $ifNull: [`${path}.sinceLastFetch`, 0] },
              { $cond: [sameRefresh, delta, 0] },
            ],
          },
          lastAccessAt: {
            $max: [`${path}.lastAccessAt`, { $literal: timestamp }],
          },
        },
      ],
    });
    const branches = Object.entries(das || {}).map(([daId, daAccess]) => ({
      case: { $eq: ['$$da.k', { $literal: daId }] },
      // prettier-ignore
      then: { // NOSONAR: MongoDB $switch requires a 'then' property
        $mergeObjects: [
          '$$da.v',
          {
            access: incrementAccess(
              '$$da.v.access',
              daAccess.count,
              daAccess.lastAccessAt,
            ),
          },
        ],
      },
    }));
    const fields = {
      access: incrementAccess('$access', count, lastAccessAt),
      _accessFlushes: buildAccessFlushes(trackerId, sequence),
    };
    if (branches.length > 0) {
      fields.das = {
        $arrayToObject: {
          $map: {
            input: { $objectToArray: { $ifNull: ['$das', {}] } },
            as: 'da',
            in: {
              k: '$$da.k',
              v: { $switch: { branches, default: '$$da.v' } },
            },
          },
        },
      };
    }
    operations.push({
      updateOne: {
        filter: {
          service,
          servicePath,
          fdaId,
          $expr: {
            $lt: [lastAppliedFlush(trackerId), sequence],
          },
        },
        update: [{ $set: fields }],
      },
    });
  }

  const collection = await getCollection();
  await collection.bulkWrite(operations, { ordered: true });
}

const usageGroupFields = {
  ...Object.fromEntries(
    Object.entries(USAGE_SUM_FIELDS).map(([field, path]) => [
      field,
      { $sum: { $ifNull: [`$${path}`, 0] } },
    ]),
  ),
  lastAccessAt: { $max: '$access.lastAccessAt' },
};

export async function aggregateFDAUsage(service) {
  const collection = await getCollection();
  try {
    const groups = await collection
      .aggregate([
        { $match: { service } },
        {
          $group: {
            _id: { $ifNull: ['$servicePath', '/'] },
            fdas: { $sum: 1 },
            ...usageGroupFields,
          },
        },
        { $sort: { _id: 1 } },
      ])
      .toArray();

    return groups.map(({ _id, ...usage }) => ({
      servicePath: _id,
      ...usage,
    }));
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error aggregating usage of service ${service}: ${e}`,
    );
  }
}

export async function regenerateFDA(
  service,
  fdaId,
  servicePath,
  setFields = {},
  unsetFields = [],
) {
  const collection = await getCollection();

  // Claim the FDA and apply the PUT body changes in the same atomic update
  const previous = await collection.findOneAndUpdate(
    {
      service,
      fdaId,
      servicePath,
      status: { $in: ['completed', 'failed'] },
    },
    buildFieldsUpdate(
      { ...setFields, status: 'fetching', progress: 0 },
      unsetFields,
    ),
    { returnDocument: 'before' },
  );

  if (!previous) {
    await throwFDANotIdleError(collection, service, fdaId, servicePath);
  }

  return { ...previous, ...setFields };
}

// Updates the fields of an FDA that is not being processed, without regenerating it
export async function updateFDAFields(
  service,
  fdaId,
  servicePath,
  setFields = {},
  unsetFields = [],
) {
  const collection = await getCollection();

  const updated = await collection.findOneAndUpdate(
    {
      service,
      fdaId,
      servicePath,
      // idle: a lazy FDA not fetched yet
      status: { $in: ['completed', 'failed', 'idle'] },
    },
    buildFieldsUpdate(setFields, unsetFields),
    { returnDocument: 'after' },
  );

  if (!updated) {
    await throwFDANotIdleError(collection, service, fdaId, servicePath);
  }

  return updated;
}

function buildFieldsUpdate(setFields, unsetFields) {
  const update = {};
  if (Object.keys(setFields).length > 0) {
    update.$set = setFields;
  }
  if (unsetFields.length > 0) {
    update.$unset = Object.fromEntries(unsetFields.map((field) => [field, '']));
  }
  return update;
}

async function throwFDANotIdleError(collection, service, fdaId, servicePath) {
  const existing = await collection.findOne({ service, fdaId, servicePath });

  if (!existing) {
    throw new FDAError(
      404,
      'NotFound',
      `FDA ${fdaId} not found in service ${service} and servicePath ${servicePath}`,
    );
  }

  // pending: the first fetch of a lazy FDA is already requested
  if (existing.status === 'fetching' || existing.status === 'pending') {
    throw new FDAError(
      409,
      'AlreadyFetching',
      `FDA ${fdaId} is already being regenerated`,
    );
  }

  throw new FDAError(
    409,
    'InvalidState',
    `FDA ${fdaId} cannot be regenerated from status ${existing.status}`,
  );
}

export async function storeDA(
  service,
  fdaId,
  servicePath,
  daId,
  description,
  query,
  params,
  timeRange,
) {
  logger.debug(
    { fdaId, daId, description, querySize: query.length },
    '[DEBUG]: storeDA',
  );
  const collection = await getCollection();
  try {
    const da = { description, query, params };
    if (timeRange) {
      da.timeRange = timeRange;
    }
    await collection.updateOne({ service, fdaId, servicePath }, [
      {
        $set: {
          [`das.${daId}`]: {
            $mergeObjects: [
              { $literal: da },
              {
                access: {
                  $ifNull: [
                    `$das.${daId}.access`,
                    { count: 0, sinceLastFetch: 0, lastAccessAt: null },
                  ],
                },
              },
            ],
          },
        },
      },
    ]);
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error storing DA ${daId} in FDA ${fdaId} of service ${service}: ${e}`,
    );
  }
}

export async function retrieveFDAs(service) {
  logger.debug('[DEBUG]: retrieveFDAs');
  const collection = await getCollection();
  try {
    return collection.find({ service }).toArray();
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving all the FDAs of service ${service}: ${e.message}`,
    );
  }
}

export async function retrieveFDA(service, fdaId, servicePath) {
  logger.debug({ fdaId }, '[DEBUG]: retrieveFDA');
  const collection = await getCollection();
  try {
    return await collection.findOne({ service, fdaId, servicePath });
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving FDA ${fdaId} of service ${service}: ${e}`,
    );
  }
}

export async function removeFDA(service, fdaId, servicePath) {
  logger.debug({ fdaId }, '[DEBUG]: removeFDA');
  const collection = await getCollection();
  try {
    const result = await collection.deleteOne({ service, fdaId, servicePath });
    if (result.deletedCount === 0) {
      throw new FDAError(
        404,
        'FDANotFound',
        `FDA ${fdaId} of the service ${service} not found.`,
      );
    }
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error deleting FDA ${fdaId} of service ${service}: ${e}`,
    );
  }
}

export async function retrieveDAs(service, fdaId, servicePath) {
  logger.debug({ fdaId }, '[DEBUG]: retrieveDAs');
  const collection = await getCollection();
  try {
    const das = await collection
      .aggregate([
        { $match: { service, fdaId, servicePath } },
        {
          $project: {
            _id: 0,
            das: {
              $map: {
                input: { $objectToArray: '$das' },
                as: 'q',
                in: {
                  id: '$$q.k',
                  description: '$$q.v.description',
                  query: '$$q.v.query',
                  params: '$$q.v.params',
                  timeRange: '$$q.v.timeRange',
                },
              },
            },
          },
        },
      ])
      .toArray();

    return das[0]?.das ?? [];
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving all the DAs of FDA ${fdaId} and service ${service}: ${e}`,
    );
  }
}

export async function retrieveDA(service, fdaId, daId, servicePath) {
  logger.debug({ fdaId, daId }, '[DEBUG]: retrieveDA');
  const collection = await getCollection();
  try {
    const result = await collection.findOne(
      { service, fdaId, servicePath },
      { projection: { [`das.${daId}`]: 1, _id: 0 } },
    );
    return result?.das?.[daId] || null;
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error retrieving getting DA of FDA ${fdaId} and service ${service}: ${e}`,
    );
  }
}

export async function updateDA(
  service,
  fdaId,
  servicePath,
  daId,
  description,
  query,
  params,
  timeRange,
) {
  logger.debug(
    { fdaId, daId, description, querySize: query?.length },
    '[DEBUG]: updateDA',
  );
  const collection = await getCollection();

  try {
    const filter = { service, fdaId, servicePath };

    const setFields = {};
    if (description !== undefined) {
      setFields[`das.${daId}.description`] = description;
    }

    if (query !== undefined) {
      setFields[`das.${daId}.query`] = query;
    }

    if (params !== undefined) {
      setFields[`das.${daId}.params`] = params;
    }

    const update = {};
    if (timeRange === null) {
      update.$unset = { [`das.${daId}.timeRange`]: '' };
    } else if (timeRange !== undefined) {
      setFields[`das.${daId}.timeRange`] = timeRange;
    }

    if (Object.keys(setFields).length > 0) {
      update.$set = setFields;
    }

    if (Object.keys(update).length === 0) {
      return; // nothing to update
    }

    await collection.updateOne(filter, update);
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error updating DA ${daId} of FDA ${fdaId} and service ${service}: ${e}`,
    );
  }
}

export async function removeDA(service, fdaId, daId, servicePath) {
  logger.debug({ fdaId, daId }, '[DEBUG]: removeDA');
  const collection = await getCollection();
  try {
    const filter = { service, fdaId, servicePath };
    const update = { $unset: { [`das.${daId}`]: '' } };
    await collection.updateOne(filter, update);
  } catch (e) {
    throw new FDAError(
      500,
      'MongoDBServerError',
      `Error removing DA ${daId} of FDA ${fdaId} and service ${service}: ${e}`,
    );
  }
}

export async function getOperationalCollectionsSnapshot() {
  const db = await getDb();
  const fdasCollection = db.collection('fdas');
  const agendaCollection = db.collection('agendaJobs');

  const [
    fdasTotal,
    fdasByStatus,
    fdasByServiceAndPath,
    dasTotalAgg,
    agendaTotal,
    agendaFailed,
    agendaLocked,
    agendaByName,
    agendaRunning,
  ] = await Promise.all([
    fdasCollection.countDocuments({}),
    fdasCollection
      .aggregate([
        {
          $group: {
            _id: { $ifNull: ['$status', 'unknown'] },
            count: { $sum: 1 },
          },
        },
      ])
      .toArray(),
    fdasCollection
      .aggregate([
        {
          $group: {
            _id: {
              service: { $ifNull: ['$service', 'unknown'] },
              servicePath: { $ifNull: ['$servicePath', '/'] },
            },
            count: { $sum: 1 },
            ...usageGroupFields,
          },
        },
      ])
      .toArray(),
    fdasCollection
      .aggregate([
        {
          $project: {
            daCount: {
              $size: {
                $ifNull: [{ $objectToArray: '$das' }, []],
              },
            },
          },
        },
        {
          $group: {
            _id: null,
            total: { $sum: '$daCount' },
          },
        },
      ])
      .toArray(),
    agendaCollection.countDocuments({}),
    agendaCollection.countDocuments({ failCount: { $gt: 0 } }),
    agendaCollection.countDocuments({ lockedAt: { $ne: null } }),
    agendaCollection
      .aggregate([
        {
          $group: {
            _id: { $ifNull: ['$name', 'unknown'] },
            count: { $sum: 1 },
          },
        },
      ])
      .toArray(),
    agendaCollection
      .aggregate([
        {
          $match: {
            lockedAt: { $ne: null },
            lastRunAt: { $ne: null },
            $expr: {
              $or: [
                { $eq: [{ $ifNull: ['$lastFinishedAt', null] }, null] },
                { $gt: ['$lastRunAt', '$lastFinishedAt'] },
              ],
            },
          },
        },
        {
          $group: {
            _id: { $ifNull: ['$name', 'unknown'] },
            oldestRunAt: { $min: '$lastRunAt' },
          },
        },
      ])
      .toArray(),
  ]);
  const snapshotTime = Date.now();

  return {
    fdasTotal,
    dasTotal: dasTotalAgg[0]?.total || 0,
    fdasByStatus: fdasByStatus.map((item) => ({
      status: item._id,
      count: item.count,
    })),
    fdasByServiceAndPath: fdasByServiceAndPath.map(({ _id, ...usage }) => ({
      service: _id.service,
      servicePath: _id.servicePath,
      ...usage,
    })),
    agenda: {
      total: agendaTotal,
      failed: agendaFailed,
      locked: agendaLocked,
      byName: agendaByName.map((item) => ({
        name: item._id,
        count: item.count,
      })),
      runningMaxAge: agendaRunning.map((item) => ({
        name: item._id,
        seconds: Math.max(
          0,
          Math.floor((snapshotTime - new Date(item.oldestRunAt)) / 1000),
        ),
      })),
    },
  };
}
