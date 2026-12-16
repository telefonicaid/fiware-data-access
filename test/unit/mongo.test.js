// Copyright 2025 Telefonica Soluciones de Informatica y Comunicaciones de Espana, S.A.U.
// PROJECT: fiware-data-access
//
// This software and / or computer program has been developed by Telefonica Soluciones
// de Informatica y Comunicaciones de Espana, S.A.U (hereinafter TSOL) and is protected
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

import { beforeEach, describe, expect, jest, test } from '@jest/globals';

const loggerMock = {
  debug: jest.fn(),
};

const mongoClientCtorMock = jest.fn();

let collectionMock;
let dbMock;
let clientMock;

async function loadMongoModule({ connectError } = {}) {
  jest.resetModules();

  loggerMock.debug.mockReset();
  mongoClientCtorMock.mockReset();

  collectionMock = {
    dropIndex: jest.fn().mockResolvedValue(undefined),
    createIndex: jest.fn(),
    countDocuments: jest.fn().mockResolvedValue(0),
    insertOne: jest.fn().mockResolvedValue(undefined),
    updateOne: jest.fn().mockResolvedValue({ matchedCount: 1 }),
    bulkWrite: jest.fn().mockResolvedValue(undefined),
    findOneAndUpdate: jest.fn().mockResolvedValue({ id: 'prev' }),
    findOne: jest.fn().mockResolvedValue({ status: 'completed' }),
    deleteOne: jest.fn().mockResolvedValue({ deletedCount: 1 }),
    aggregate: jest.fn().mockReturnValue({
      toArray: jest.fn().mockResolvedValue([{ das: [] }]),
    }),
    find: jest.fn().mockReturnValue({
      toArray: jest.fn().mockResolvedValue([]),
    }),
  };

  dbMock = {
    databaseName: 'test-db',
    collection: jest.fn(() => collectionMock),
  };

  clientMock = {
    connect: connectError
      ? jest.fn().mockRejectedValue(connectError)
      : jest.fn().mockResolvedValue(undefined),
    db: jest.fn(() => dbMock),
    close: jest.fn().mockResolvedValue(undefined),
  };

  mongoClientCtorMock.mockImplementation(() => clientMock);

  await jest.unstable_mockModule('mongodb', () => ({
    MongoClient: mongoClientCtorMock,
  }));

  await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
    config: {
      mongo: {
        uri: 'mongodb://mongo:27017/test-db',
      },
    },
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    getBasicLogger: () => loggerMock,
  }));

  const mod = await import('../../src/lib/utils/mongo.js');
  return { ...mod, collectionMock, clientMock };
}

describe('mongo utils', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  test('reserves downloads with an atomic scoped increment and database-time checks', async () => {
    const { claimFDADownload, collectionMock } = await loadMongoModule();
    const fda = {
      service: 'svc',
      servicePath: '/a',
      fdaId: 'fda1',
      visibility: 'public',
      downloadPolicy: { maxDownloads: 5 },
    };
    await claimFDADownload(fda);
    const [filter, update, options] =
      collectionMock.findOneAndUpdate.mock.calls[0];
    expect(filter).toMatchObject({
      service: 'svc',
      servicePath: '/a',
      fdaId: 'fda1',
      visibility: 'public',
    });
    expect(filter.$expr.$and).toHaveLength(2);
    expect(JSON.stringify(filter.$expr)).toContain('$$NOW');
    expect(JSON.stringify(filter.$expr)).toContain('$downloadsUsed');
    expect(update).toEqual({ $inc: { downloadsUsed: 1 } });
    expect(options).toEqual({ returnDocument: 'after' });
  });

  test('does not write for unrestricted legacy FDAs', async () => {
    const { claimFDADownload, collectionMock } = await loadMongoModule();
    await claimFDADownload({});
    expect(collectionMock.findOneAndUpdate).not.toHaveBeenCalled();
  });

  test.each([
    [true, 'FDAExpired'],
    [false, 'DownloadLimitReached'],
  ])('denies a failed reservation (expired=%s)', async (expired, type) => {
    const { claimFDADownload, collectionMock } = await loadMongoModule();
    collectionMock.findOneAndUpdate.mockResolvedValue(null);
    collectionMock.aggregate.mockReturnValue({
      toArray: jest.fn().mockResolvedValue([{ expired }]),
    });
    await expect(
      claimFDADownload({ downloadPolicy: { maxDownloads: 1 } }),
    ).rejects.toMatchObject({ status: 410, type });
  });

  test('fails closed when the reservation cannot be persisted', async () => {
    const { claimFDADownload, collectionMock } = await loadMongoModule();
    collectionMock.findOneAndUpdate.mockRejectedValue(new Error('offline'));
    await expect(
      claimFDADownload({ downloadPolicy: { maxDownloads: 1 } }),
    ).rejects.toMatchObject({
      status: 503,
      type: 'DownloadAuthorizationUnavailable',
    });
  });

  test('persists each FDA and its DA counters atomically with an idempotent sequence', async () => {
    const { recordFDAAccesses, collectionMock } = await loadMongoModule();
    const lastFetch = new Date('2026-10-01T00:00:00Z');
    const lastAccessAt = new Date('2026-10-02T00:00:00Z');
    await recordFDAAccesses([
      {
        service: 'svc',
        servicePath: '/sp',
        fdaId: 'fda1',
        trackerId: 'tracker1',
        sequence: 3,
        lastFetch,
        count: 2,
        lastAccessAt,
        das: { da1: { count: 2, lastAccessAt } },
      },
    ]);
    const [operations, options] = collectionMock.bulkWrite.mock.calls[0];
    expect(options).toEqual({ ordered: true });
    expect(operations).toHaveLength(1);
    expect(operations[0].updateOne.filter).toEqual({
      service: 'svc',
      servicePath: '/sp',
      fdaId: 'fda1',
      $expr: {
        $lt: [
          {
            $ifNull: [
              {
                $cond: [
                  { $isNumber: '$_accessFlushes.tracker1' },
                  '$_accessFlushes.tracker1',
                  '$_accessFlushes.tracker1.sequence',
                ],
              },
              0,
            ],
          },
          3,
        ],
      },
    });
    const fields = operations[0].updateOne.update[0].$set;
    const [keptFlushes, ownFlush] = fields._accessFlushes.$mergeObjects;
    expect(ownFlush).toEqual({
      tracker1: { sequence: { $literal: 3 }, at: '$$NOW' },
    });
    expect(keptFlushes.$arrayToObject.$filter.input).toEqual({
      $objectToArray: { $ifNull: ['$_accessFlushes', {}] },
    });
    expect(keptFlushes.$arrayToObject.$filter.cond.$and[1]).toEqual({
      $gte: ['$$flush.v.at', { $subtract: ['$$NOW', 7 * 24 * 60 * 60 * 1000] }],
    });
    expect(fields.access.$mergeObjects[1].sinceLastFetch.$add[1]).toEqual({
      $cond: [
        { $eq: [{ $ifNull: ['$lastFetch', null] }, { $literal: lastFetch }] },
        2,
        0,
      ],
    });
    expect(fields.das.$arrayToObject.$map.input).toEqual({
      $objectToArray: { $ifNull: ['$das', {}] },
    });
  });

  test('completes a refresh and resets FDA and DA generations in one write', async () => {
    const { updateFDAStatus, collectionMock } = await loadMongoModule();
    const lastRefresh = { durationMs: 123, bytesFetched: 456 };
    await updateFDAStatus({
      service: 'svc',
      servicePath: '/sp',
      fdaId: 'fda1',
      status: 'completed',
      progress: 100,
      lastRefresh,
    });
    const [filter, pipeline] = collectionMock.updateOne.mock.calls[0];
    expect(filter).toEqual({
      service: 'svc',
      servicePath: '/sp',
      fdaId: 'fda1',
    });
    expect(pipeline[0].$set.lastRefresh).toEqual({ $literal: lastRefresh });
    expect(pipeline[0].$set.lastFetch).toEqual(expect.any(Date));
    expect(pipeline[0].$set.access.$mergeObjects.at(-1)).toEqual({
      sinceLastFetch: 0,
    });
    expect(
      pipeline[0].$set.das.$arrayToObject.$map.in.v.$mergeObjects[1].access.$mergeObjects.at(
        -1,
      ),
    ).toEqual({ sinceLastFetch: 0 });
    expect(pipeline[1]).toEqual({ $unset: ['error'] });
  });

  test('aggregates every accounting figure within the requested service', async () => {
    const { aggregateFDAUsage, collectionMock } = await loadMongoModule();
    const usage = {
      fdas: 2,
      bytes: 10,
      objects: 3,
      partitions: 2,
      queries: 5,
      sinceLastFetch: 1,
      refreshDurationMs: 123,
      refreshBytesFetched: 456,
      lastAccessAt: null,
    };
    collectionMock.aggregate.mockReturnValueOnce({
      toArray: jest.fn().mockResolvedValue([{ _id: '/sp', ...usage }]),
    });
    await expect(aggregateFDAUsage('svc')).resolves.toEqual([
      { servicePath: '/sp', ...usage },
    ]);
    const [pipeline] = collectionMock.aggregate.mock.calls[0];
    expect(pipeline[0]).toEqual({ $match: { service: 'svc' } });
    expect(pipeline[1].$group).toMatchObject({
      _id: { $ifNull: ['$servicePath', '/'] },
      queries: { $sum: { $ifNull: ['$access.count', 0] } },
      partitions: { $sum: { $ifNull: ['$storage.partitions', 0] } },
      refreshBytesFetched: {
        $sum: { $ifNull: ['$lastRefresh.bytesFetched', 0] },
      },
    });
  });

  test('createIndex wraps connection failures as MongoConnectionError', async () => {
    const { createIndex } = await loadMongoModule({
      connectError: new Error('cannot connect'),
    });

    await expect(createIndex()).rejects.toMatchObject({
      status: 503,
      type: 'MongoConnectionError',
    });
  });

  test('createFDAMongo wraps unexpected insert errors', async () => {
    const { createFDAMongo, collectionMock } = await loadMongoModule();

    collectionMock.insertOne.mockRejectedValueOnce(new Error('insert fail'));

    await expect(
      createFDAMongo({
        fdaId: 'fdaA',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/sp',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('createFDAMongo marks only-fresh FDAs as completed immediately', async () => {
    const { createFDAMongo, collectionMock } = await loadMongoModule();

    await createFDAMongo({
      fdaId: 'fdaA',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/sp',
      description: 'desc',
      refreshPolicy: { type: 'none' },
      cached: false,
    });

    expect(collectionMock.insertOne).toHaveBeenCalledWith(
      expect.objectContaining({
        fdaId: 'fdaA',
        cached: false,
        status: 'completed',
        progress: 100,
        initFetch: null,
        lastFetch: null,
      }),
    );
  });

  test('createFDAMongo stores validationMode and schema metadata when provided', async () => {
    const { createFDAMongo, collectionMock } = await loadMongoModule();

    await createFDAMongo({
      fdaId: 'fdaA',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/sp',
      description: 'desc',
      refreshPolicy: { type: 'none' },
      cached: true,
      datasourceId: 'default',
      validationMode: 'strict',
      schema: [{ name: 'id', type: 'INTEGER' }],
      downloadPolicy: {
        maxDownloads: 5,
        expirationDate: new Date('2027-01-01T00:00:00Z'),
      },
    });

    expect(collectionMock.insertOne).toHaveBeenCalledWith(
      expect.objectContaining({
        validationMode: 'strict',
        schema: [{ name: 'id', type: 'INTEGER' }],
        downloadsUsed: 0,
        downloadPolicy: {
          maxDownloads: 5,
          expirationDate: new Date('2027-01-01T00:00:00Z'),
        },
      }),
    );
  });

  test('createFDAMongo stores datasourceId when it is the default datasource', async () => {
    const { createFDAMongo, collectionMock } = await loadMongoModule();

    await createFDAMongo({
      fdaId: 'fdaA',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/sp',
      description: 'desc',
      refreshPolicy: {
        type: 'none',
      },
    });

    expect(collectionMock.insertOne).toHaveBeenCalledWith(
      expect.objectContaining({ datasourceId: 'default' }),
    );
  });

  test('createDatasource maps duplicate keys to DuplicatedKey', async () => {
    const { createDatasource, collectionMock } = await loadMongoModule();

    collectionMock.insertOne.mockRejectedValueOnce({ code: 11000 });

    await expect(
      createDatasource('svc', 'default', 'postgres', { host: 'db' }),
    ).rejects.toMatchObject({
      status: 409,
      type: 'DuplicatedKey',
    });
  });

  test('createDatasource wraps unexpected insert errors', async () => {
    const { createDatasource, collectionMock } = await loadMongoModule();

    collectionMock.insertOne.mockRejectedValueOnce(new Error('insert ds fail'));

    await expect(
      createDatasource('svc', 'default', 'postgres', { host: 'db' }),
    ).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveDatasources wraps datasource query errors', async () => {
    const { retrieveDatasources, collectionMock } = await loadMongoModule();

    collectionMock.find.mockImplementationOnce(() => {
      throw new Error('find datasources fail');
    });

    await expect(retrieveDatasources('svc')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveDatasource wraps datasource lookup errors', async () => {
    const { retrieveDatasource, collectionMock } = await loadMongoModule();

    collectionMock.findOne.mockRejectedValueOnce(new Error('lookup fail'));

    await expect(retrieveDatasource('svc', 'default')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('updateDatasource returns early when no fields are provided', async () => {
    const { updateDatasource, collectionMock } = await loadMongoModule();

    await updateDatasource('svc', 'default', undefined, undefined);

    expect(collectionMock.updateOne).not.toHaveBeenCalled();
  });

  test('updateDatasource throws DatasourceNotFound when no datasource matches', async () => {
    const { updateDatasource, collectionMock } = await loadMongoModule();

    collectionMock.updateOne.mockResolvedValueOnce({ matchedCount: 0 });

    await expect(
      updateDatasource('svc', 'missing', 'postgres', { host: 'db' }),
    ).rejects.toMatchObject({
      status: 404,
      type: 'DatasourceNotFound',
    });
  });

  test('updateDatasource wraps unexpected update errors', async () => {
    const { updateDatasource, collectionMock } = await loadMongoModule();

    collectionMock.updateOne.mockRejectedValueOnce(new Error('update ds fail'));

    await expect(
      updateDatasource('svc', 'default', 'postgres', { host: 'db' }),
    ).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('removeDatasource throws DatasourceNotFound when no datasource matches', async () => {
    const { removeDatasource, collectionMock } = await loadMongoModule();

    collectionMock.deleteOne.mockResolvedValueOnce({ deletedCount: 0 });

    await expect(removeDatasource('svc', 'missing')).rejects.toMatchObject({
      status: 404,
      type: 'DatasourceNotFound',
    });
  });

  test('removeDatasource wraps delete errors', async () => {
    const { removeDatasource, collectionMock } = await loadMongoModule();

    collectionMock.deleteOne.mockRejectedValueOnce(new Error('delete fail'));

    await expect(removeDatasource('svc', 'default')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('updateFDAStatus includes optional error in update payload', async () => {
    const { updateFDAStatus, collectionMock } = await loadMongoModule();

    await updateFDAStatus({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      status: 'failed',
      progress: 0,
      error: 'boom',
    });

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fdaA', servicePath: '/sp' },
      {
        $set: expect.objectContaining({
          status: 'failed',
          progress: 0,
          error: 'boom',
        }),
      },
    );
  });

  test('updateFDAStorage persists storage for the scoped FDA', async () => {
    const { updateFDAStorage, collectionMock } = await loadMongoModule();
    const storage = { size: 123, objects: 2 };

    await updateFDAStorage('svc', 'fdaA', '/sp', storage);

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fdaA', servicePath: '/sp' },
      { $set: { storage } },
    );
  });

  test('updateFDAStatus updates initFetch timestamp on each fetching status update', async () => {
    const { updateFDAStatus, collectionMock } = await loadMongoModule();

    await updateFDAStatus({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      status: 'fetching',
      progress: 10,
    });

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fdaA', servicePath: '/sp' },
      {
        $set: expect.objectContaining({
          status: 'fetching',
          progress: 10,
          initFetch: expect.any(Date),
        }),
      },
    );
  });

  describe('fetch lock', () => {
    const lock = {
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      owner: 'owner-1',
    };
    const scope = { service: 'svc', fdaId: 'fdaA', servicePath: '/sp' };

    test('claimFDAForFetch takes a free or expired lock of an FDA that is not being deleted', async () => {
      const { claimFDAForFetch, collectionMock } = await loadMongoModule();
      const before = Date.now();

      await expect(claimFDAForFetch(lock)).resolves.toBe(true);

      const [filter, update] = collectionMock.updateOne.mock.calls[0];
      expect(filter).toEqual({
        ...scope,
        status: { $ne: 'deleting' },
        $or: [
          { fetchLock: null },
          { 'fetchLock.expiresAt': { $lte: expect.any(Date) } },
        ],
      });
      expect(update.$set).toEqual({
        status: 'fetching',
        progress: 10,
        initFetch: expect.any(Date),
        fetchLock: { owner: 'owner-1', expiresAt: expect.any(Date) },
      });
      expect(update.$set.fetchLock.expiresAt.getTime()).toBeGreaterThanOrEqual(
        before + 10 * 60 * 1000,
      );
    });

    test.each([
      ['missing', null],
      ['being deleted', { status: 'deleting' }],
    ])(
      'claimFDAForFetch returns false when the FDA is %s',
      async (_case, fda) => {
        const { claimFDAForFetch, collectionMock } = await loadMongoModule();
        collectionMock.updateOne.mockResolvedValueOnce({ matchedCount: 0 });
        collectionMock.findOne.mockResolvedValueOnce(fda);

        await expect(claimFDAForFetch(lock)).resolves.toBe(false);
        expect(collectionMock.findOne).toHaveBeenCalledWith(scope, {
          projection: { status: 1 },
        });
      },
    );

    test('claimFDAForFetch throws FDABusy when another job holds the lock', async () => {
      const { claimFDAForFetch, collectionMock } = await loadMongoModule();
      collectionMock.updateOne.mockResolvedValueOnce({ matchedCount: 0 });
      collectionMock.findOne.mockResolvedValueOnce({ status: 'transforming' });

      await expect(claimFDAForFetch(lock)).rejects.toMatchObject({
        status: 409,
        type: 'FDABusy',
      });
    });

    test('renewFetchLock extends the lease only for its owner', async () => {
      const { renewFetchLock, collectionMock } = await loadMongoModule();

      await expect(renewFetchLock(lock)).resolves.toBe(true);
      expect(collectionMock.updateOne).toHaveBeenCalledWith(
        { ...scope, 'fetchLock.owner': 'owner-1' },
        { $set: { 'fetchLock.expiresAt': expect.any(Date) } },
      );

      collectionMock.updateOne.mockResolvedValueOnce({ matchedCount: 0 });
      await expect(renewFetchLock(lock)).resolves.toBe(false);
    });

    test('releaseFetchLock only removes the lock of its owner', async () => {
      const { releaseFetchLock, collectionMock } = await loadMongoModule();

      await releaseFetchLock(lock);

      expect(collectionMock.updateOne).toHaveBeenCalledWith(
        { ...scope, 'fetchLock.owner': 'owner-1' },
        { $unset: { fetchLock: '' } },
      );
    });

    test('updateFDAStatus with fetchLockOwner completes and releases the lock in the same write', async () => {
      const { updateFDAStatus, collectionMock } = await loadMongoModule();

      await expect(
        updateFDAStatus({
          ...scope,
          status: 'completed',
          progress: 100,
          lastRefresh: { durationMs: 1, bytesFetched: 2 },
          fetchLockOwner: 'owner-1',
        }),
      ).resolves.toBe(true);

      const [filter, pipeline] = collectionMock.updateOne.mock.calls[0];
      expect(filter).toEqual({ ...scope, 'fetchLock.owner': 'owner-1' });
      expect(pipeline[1]).toEqual({ $unset: ['error', 'fetchLock'] });
    });

    test('updateFDAStatus with fetchLockOwner fails and releases the lock in the same write', async () => {
      const { updateFDAStatus, collectionMock } = await loadMongoModule();

      await updateFDAStatus({
        ...scope,
        status: 'failed',
        progress: 0,
        error: 'boom',
        fetchLockOwner: 'owner-1',
      });

      expect(collectionMock.updateOne).toHaveBeenCalledWith(
        { ...scope, 'fetchLock.owner': 'owner-1' },
        {
          $set: expect.objectContaining({ status: 'failed', error: 'boom' }),
          $unset: { fetchLock: '' },
        },
      );
    });

    test('updateFDAStatus returns false when the lock belongs to another job', async () => {
      const { updateFDAStatus, collectionMock } = await loadMongoModule();
      collectionMock.updateOne.mockResolvedValueOnce({ matchedCount: 0 });

      await expect(
        updateFDAStatus({
          ...scope,
          status: 'failed',
          progress: 0,
          fetchLockOwner: 'owner-1',
        }),
      ).resolves.toBe(false);
    });
  });

  test('claimFDAForDeletion only claims FDAs that are not being fetched', async () => {
    const { claimFDAForDeletion, collectionMock } = await loadMongoModule();
    collectionMock.findOneAndUpdate.mockResolvedValueOnce({
      status: 'completed',
    });

    const claimed = await claimFDAForDeletion('svc', 'fdaA', '/sp');

    expect(claimed).toEqual({ status: 'completed' });
    expect(collectionMock.findOneAndUpdate).toHaveBeenCalledWith(
      {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/sp',
        status: { $in: ['completed', 'failed', 'idle', 'deleting'] },
      },
      { $set: { status: 'deleting' } },
      { returnDocument: 'before' },
    );
  });

  test('claimOnDemandRefresh claims idle or stale FDAs outside the retry backoff', async () => {
    const { claimOnDemandRefresh, collectionMock } = await loadMongoModule();
    const staleBefore = new Date('2026-10-15T10:00:00Z');
    const retryBefore = new Date('2026-10-15T09:59:00Z');
    const pendingBefore = new Date('2026-10-15T09:50:00Z');
    collectionMock.findOneAndUpdate.mockResolvedValueOnce({ status: 'idle' });

    const claimed = await claimOnDemandRefresh({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      staleBefore,
      retryBefore,
      pendingBefore,
    });

    expect(claimed).toEqual({ status: 'idle' });
    expect(collectionMock.findOneAndUpdate).toHaveBeenCalledWith(
      {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/sp',
        $and: [
          {
            $or: [
              {
                status: {
                  $nin: [
                    'pending',
                    'fetching',
                    'transforming',
                    'uploading',
                    'deleting',
                  ],
                },
              },
              {
                status: 'pending',
                pendingSince: { $not: { $gte: pendingBefore } },
              },
            ],
          },
          { $or: [{ lastFetch: null }, { lastFetch: { $lt: staleBefore } }] },
          {
            $or: [
              { status: { $ne: 'failed' } },
              { failedAt: null },
              { failedAt: { $lt: retryBefore } },
            ],
          },
        ],
      },
      {
        $set: {
          status: 'pending',
          progress: 0,
          pendingSince: expect.any(Date),
        },
      },
      { returnDocument: 'before' },
    );
  });

  test('claimOnDemandRefresh only claims never fetched FDAs when they do not expire', async () => {
    const { claimOnDemandRefresh, collectionMock } = await loadMongoModule();
    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);

    await expect(
      claimOnDemandRefresh({
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/sp',
        staleBefore: null,
        retryBefore: new Date(),
      }),
    ).resolves.toBeNull();

    const [filter] = collectionMock.findOneAndUpdate.mock.calls[0];
    expect(filter.$and[1]).toEqual({ $or: [{ lastFetch: null }] });
  });

  test('releaseOnDemandRefresh restores the status of a pending claim', async () => {
    const { releaseOnDemandRefresh, collectionMock } = await loadMongoModule();

    await releaseOnDemandRefresh({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      status: 'idle',
    });

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fdaA', servicePath: '/sp', status: 'pending' },
      { $set: { status: 'idle' } },
    );
  });

  test('claimFDAForDeletion returns null when FDA is being fetched', async () => {
    const { claimFDAForDeletion, collectionMock } = await loadMongoModule();
    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);

    await expect(claimFDAForDeletion('svc', 'fdaA', '/sp')).resolves.toBeNull();
  });

  test('updateFDAStatus clears the previous error once a fetch completes', async () => {
    const { updateFDAStatus, collectionMock } = await loadMongoModule();

    await updateFDAStatus({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      status: 'completed',
      progress: 100,
    });

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fdaA', servicePath: '/sp' },
      {
        $set: expect.objectContaining({
          status: 'completed',
          progress: 100,
          lastFetch: expect.any(Date),
        }),
        $unset: { error: '' },
      },
    );
  });

  test('updateFDAStatus keeps the start of the last successful fetch', async () => {
    const { updateFDAStatus, collectionMock } = await loadMongoModule();

    await updateFDAStatus({
      service: 'svc',
      fdaId: 'fdaA',
      servicePath: '/sp',
      status: 'completed',
      progress: 100,
      lastRefresh: { durationMs: 10, bytesFetched: 20 },
    });

    const [, pipeline] = collectionMock.updateOne.mock.calls[0];
    expect(pipeline[0].$set).toMatchObject({
      status: 'completed',
      lastFetch: expect.any(Date),
      lastFetchStartedAt: '$initFetch',
    });
  });

  test('regenerateFDA throws NotFound when FDA does not exist', async () => {
    const { regenerateFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce(null);

    await expect(regenerateFDA('svc', 'missing', '/sp')).rejects.toMatchObject({
      status: 404,
      type: 'NotFound',
    });
  });

  test('regenerateFDA NotFound error keeps explicit message text', async () => {
    const { regenerateFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce(null);

    await expect(regenerateFDA('svcA', 'fdaZ', '/sp')).rejects.toMatchObject({
      message: 'FDA fdaZ not found in service svcA and servicePath /sp',
    });
  });

  test('regenerateFDA throws AlreadyFetching when FDA is already fetching', async () => {
    const { regenerateFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce({ status: 'fetching' });

    await expect(regenerateFDA('svc', 'fdaA', '/sp')).rejects.toMatchObject({
      status: 409,
      type: 'AlreadyFetching',
    });
  });

  test('regenerateFDA applies the updated fields in the same claim', async () => {
    const { regenerateFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce({
      fdaId: 'fdaA',
      status: 'completed',
      objStgConf: {},
    });

    const result = await regenerateFDA(
      'svc',
      'fdaA',
      '/sp',
      { objStgConf: { partition: 'month' } },
      ['lastFetch'],
    );

    expect(collectionMock.findOneAndUpdate).toHaveBeenCalledWith(
      {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/sp',
        status: { $in: ['completed', 'failed'] },
      },
      {
        $set: {
          objStgConf: { partition: 'month' },
          status: 'fetching',
          progress: 0,
        },
        $unset: { lastFetch: '' },
      },
      { returnDocument: 'before' },
    );
    expect(result).toEqual({
      fdaId: 'fdaA',
      status: 'completed',
      objStgConf: { partition: 'month' },
    });
  });

  test('updateFDAFields updates an idle FDA without claiming it', async () => {
    const { updateFDAFields, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce({
      fdaId: 'fdaA',
      status: 'completed',
    });

    const result = await updateFDAFields(
      'svc',
      'fdaA',
      '/sp',
      { description: 'new' },
      ['downloadPolicy'],
    );

    expect(collectionMock.findOneAndUpdate).toHaveBeenCalledWith(
      {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/sp',
        status: { $in: ['completed', 'failed', 'idle'] },
      },
      { $set: { description: 'new' }, $unset: { downloadPolicy: '' } },
      { returnDocument: 'after' },
    );
    expect(result).toEqual({ fdaId: 'fdaA', status: 'completed' });
  });

  test('updateFDAFields only unsets when there is nothing to set', async () => {
    const { updateFDAFields, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce({ fdaId: 'fdaA' });

    await updateFDAFields('svc', 'fdaA', '/sp', {}, ['downloadPolicy']);

    expect(collectionMock.findOneAndUpdate.mock.calls[0][1]).toEqual({
      $unset: { downloadPolicy: '' },
    });
  });

  test('updateFDAFields throws AlreadyFetching while the FDA is processing', async () => {
    const { updateFDAFields, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce({ status: 'fetching' });

    await expect(
      updateFDAFields('svc', 'fdaA', '/sp', { description: 'new' }),
    ).rejects.toMatchObject({ status: 409, type: 'AlreadyFetching' });
  });

  test('updateFDAFields throws AlreadyFetching while a lazy FDA fetch is requested', async () => {
    const { updateFDAFields, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce({ status: 'pending' });

    await expect(
      updateFDAFields('svc', 'fdaA', '/sp', { description: 'new' }),
    ).rejects.toMatchObject({ status: 409, type: 'AlreadyFetching' });
  });

  test('regenerateFDA throws InvalidState for non-regenerable statuses', async () => {
    const { regenerateFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOneAndUpdate.mockResolvedValueOnce(null);
    collectionMock.findOne.mockResolvedValueOnce({ status: 'transforming' });

    await expect(regenerateFDA('svc', 'fdaA', '/sp')).rejects.toMatchObject({
      status: 409,
      type: 'InvalidState',
    });
  });

  test('countFDAsUsingDatasource includes legacy FDAs without datasourceId for default', async () => {
    const { countFDAsUsingDatasource, collectionMock } =
      await loadMongoModule();

    collectionMock.countDocuments.mockResolvedValueOnce(3);

    await expect(countFDAsUsingDatasource('svc', 'default')).resolves.toBe(3);
    expect(collectionMock.countDocuments).toHaveBeenCalledWith({
      service: 'svc',
      $or: [{ datasourceId: 'default' }, { datasourceId: { $exists: false } }],
    });
  });

  test('storeDA wraps update errors', async () => {
    const { storeDA, collectionMock } = await loadMongoModule();

    collectionMock.updateOne.mockRejectedValueOnce(new Error('store fail'));

    await expect(
      storeDA('svc', 'fdaA', '/sp', 'daA', 'desc', 'SELECT 1', []),
    ).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveFDAs wraps query errors', async () => {
    const { retrieveFDAs, collectionMock } = await loadMongoModule();

    collectionMock.find.mockImplementationOnce(() => {
      throw new Error('find fail');
    });

    await expect(retrieveFDAs('svc')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveFDA wraps query errors', async () => {
    const { retrieveFDA, collectionMock } = await loadMongoModule();

    collectionMock.findOne.mockImplementationOnce(() => {
      throw new Error('findOne fail');
    });

    await expect(retrieveFDA('svc', 'fdaA', '/sp')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('removeFDA wraps internal FDANotFound throw into MongoDBServerError', async () => {
    const { removeFDA, collectionMock } = await loadMongoModule();

    collectionMock.deleteOne.mockResolvedValueOnce({ deletedCount: 0 });

    await expect(removeFDA('svc', 'fdaA', '/sp')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveDAs wraps aggregation errors', async () => {
    const { retrieveDAs, collectionMock } = await loadMongoModule();

    collectionMock.aggregate.mockImplementationOnce(() => {
      throw new Error('aggregate fail');
    });

    await expect(retrieveDAs('svc', 'fdaA', '/sp')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('retrieveDA wraps query errors', async () => {
    const { retrieveDA, collectionMock } = await loadMongoModule();

    collectionMock.findOne.mockRejectedValueOnce(new Error('retrieve da fail'));

    await expect(retrieveDA('svc', 'fdaA', 'daA', '/sp')).rejects.toMatchObject(
      {
        status: 500,
        type: 'MongoDBServerError',
      },
    );
  });

  test('updateDA returns early when there are no fields to update', async () => {
    const { updateDA, collectionMock } = await loadMongoModule();

    await updateDA(
      'svc',
      'fdaA',
      '/sp',
      'daA',
      undefined,
      undefined,
      undefined,
    );

    expect(collectionMock.updateOne).not.toHaveBeenCalled();
  });

  test('storeDA persists timeRange only when provided', async () => {
    const { storeDA, collectionMock } = await loadMongoModule();

    await storeDA('svc', 'fdaA', '/sp', 'daA', 'desc', 'SELECT 1', [], {
      start: 'start',
    });
    await storeDA('svc', 'fdaA', '/sp', 'daB', 'desc', 'SELECT 1', []);

    const literalOf = (call, daId) =>
      call[1][0].$set[`das.${daId}`].$mergeObjects[0].$literal;

    expect(literalOf(collectionMock.updateOne.mock.calls[0], 'daA')).toEqual({
      description: 'desc',
      query: 'SELECT 1',
      params: [],
      timeRange: { start: 'start' },
    });
    expect(literalOf(collectionMock.updateOne.mock.calls[1], 'daB')).toEqual({
      description: 'desc',
      query: 'SELECT 1',
      params: [],
    });
  });

  test('updateDA sets or removes timeRange', async () => {
    const { updateDA, collectionMock } = await loadMongoModule();

    await updateDA('svc', 'fdaA', '/sp', 'daA', undefined, 'SELECT 1', [], {
      finish: 'finish',
    });
    await updateDA(
      'svc',
      'fdaA',
      '/sp',
      'daA',
      undefined,
      'SELECT 1',
      [],
      null,
    );

    expect(collectionMock.updateOne.mock.calls[0][1]).toEqual({
      $set: {
        'das.daA.query': 'SELECT 1',
        'das.daA.params': [],
        'das.daA.timeRange': { finish: 'finish' },
      },
    });
    expect(collectionMock.updateOne.mock.calls[1][1]).toEqual({
      $unset: { 'das.daA.timeRange': '' },
      $set: { 'das.daA.query': 'SELECT 1', 'das.daA.params': [] },
    });
  });

  test('updateDA wraps update errors', async () => {
    const { updateDA, collectionMock } = await loadMongoModule();

    collectionMock.updateOne.mockRejectedValueOnce(new Error('update fail'));

    await expect(
      updateDA('svc', 'fdaA', '/sp', 'daA', 'desc', 'SELECT 1', []),
    ).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('removeDA wraps update errors', async () => {
    const { removeDA, collectionMock } = await loadMongoModule();

    collectionMock.updateOne.mockRejectedValueOnce(new Error('remove fail'));

    await expect(removeDA('svc', 'fdaA', 'daA', '/sp')).rejects.toMatchObject({
      status: 500,
      type: 'MongoDBServerError',
    });
  });

  test('getOperationalCollectionsSnapshot summarizes collection counters', async () => {
    const { getOperationalCollectionsSnapshot } = await loadMongoModule();

    const fdasCollectionMock = {
      countDocuments: jest.fn().mockResolvedValueOnce(3),
      aggregate: jest
        .fn()
        .mockReturnValueOnce({
          toArray: jest.fn().mockResolvedValue([
            { _id: 'completed', count: 2 },
            { _id: 'failed', count: 1 },
          ]),
        })
        .mockReturnValueOnce({
          toArray: jest.fn().mockResolvedValue([
            {
              _id: { service: 'svc', servicePath: '/sp' },
              count: 3,
            },
          ]),
        })
        .mockReturnValueOnce({
          toArray: jest.fn().mockResolvedValue([{ _id: null, total: 4 }]),
        }),
    };
    const agendaCollectionMock = {
      countDocuments: jest
        .fn()
        .mockResolvedValueOnce(7)
        .mockResolvedValueOnce(2)
        .mockResolvedValueOnce(1),
      aggregate: jest
        .fn()
        .mockReturnValueOnce({
          toArray: jest.fn().mockResolvedValue([
            { _id: 'refresh-fda', count: 5 },
            { _id: 'clean-partition', count: 2 },
          ]),
        })
        .mockReturnValueOnce({
          toArray: jest.fn().mockResolvedValue([
            {
              _id: 'refresh-fda',
              oldestRunAt: new Date('2026-12-10T09:58:30.000Z'),
            },
          ]),
        }),
    };
    dbMock.collection.mockImplementation((name) => {
      if (name === 'fdas') {
        return fdasCollectionMock;
      }
      if (name === 'agendaJobs') {
        return agendaCollectionMock;
      }
      return collectionMock;
    });

    jest.useFakeTimers({ now: new Date('2026-12-10T10:00:00.900Z') });
    const snapshot = await getOperationalCollectionsSnapshot().finally(() =>
      jest.useRealTimers(),
    );

    expect(snapshot).toEqual({
      fdasTotal: 3,
      dasTotal: 4,
      fdasByStatus: [
        { status: 'completed', count: 2 },
        { status: 'failed', count: 1 },
      ],
      fdasByServiceAndPath: [{ service: 'svc', servicePath: '/sp', count: 3 }],
      agenda: {
        total: 7,
        failed: 2,
        locked: 1,
        byName: [
          { name: 'refresh-fda', count: 5 },
          { name: 'clean-partition', count: 2 },
        ],
        runningMaxAge: [{ name: 'refresh-fda', seconds: 90 }],
      },
    });
  });

  test('validateMongoDatasourceConnection throws when uri or database is missing', async () => {
    const { validateMongoDatasourceConnection } = await loadMongoModule();

    await expect(validateMongoDatasourceConnection({})).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDatasourceConnection',
      message: 'Mongo datasource config must include uri and database',
    });

    await expect(
      validateMongoDatasourceConnection({ uri: 'mongodb://x' }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDatasourceConnection',
    });
  });

  test('validateMongoDatasourceConnection wraps ping failure', async () => {
    const { validateMongoDatasourceConnection } = await loadMongoModule();

    const fakeClient = {
      db: jest.fn(() => ({
        command: jest.fn().mockRejectedValue(new Error('ping failed')),
      })),
      close: jest.fn().mockResolvedValue(undefined),
    };

    mongoClientCtorMock.mockImplementationOnce(() => fakeClient);

    await expect(
      validateMongoDatasourceConnection({
        uri: 'mongodb://localhost:27017',
        database: 'test-db',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDatasourceConnection',
      message: expect.stringContaining('ping failed'),
    });

    expect(fakeClient.close).toHaveBeenCalled();
  });

  test('validateMongoDatasourceConnection succeeds when ping works', async () => {
    const { validateMongoDatasourceConnection } = await loadMongoModule();

    const fakeClient = {
      db: jest.fn(() => ({
        command: jest.fn().mockResolvedValue({ ok: 1 }),
      })),
      close: jest.fn().mockResolvedValue(undefined),
    };

    mongoClientCtorMock.mockImplementationOnce(() => fakeClient);

    await expect(
      validateMongoDatasourceConnection({
        uri: 'mongodb://localhost:27017',
        database: 'test-db',
      }),
    ).resolves.toBeUndefined();

    expect(fakeClient.db).toHaveBeenCalledWith('test-db');
    expect(fakeClient.close).toHaveBeenCalled();
  });

  test('assertAllowedMongoAggregationStage rejects non-object stages', async () => {
    const { assertAllowedMongoAggregationStage } = await loadMongoModule();

    expect(() => assertAllowedMongoAggregationStage(null)).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA aggregation stages must be JSON objects',
      }),
    );
  });

  test('assertAllowedMongoAggregationStage rejects stages with multiple operators', async () => {
    const { assertAllowedMongoAggregationStage } = await loadMongoModule();

    expect(() =>
      assertAllowedMongoAggregationStage({
        $match: { status: 'ok' },
        $sort: { ts: -1 },
      }),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA aggregation stages must define a single operator',
      }),
    );
  });

  test('assertAllowedMongoAggregationStage accepts an allowed stage', async () => {
    const { assertAllowedMongoAggregationStage } = await loadMongoModule();

    expect(() =>
      assertAllowedMongoAggregationStage({ $match: { status: 'ok' } }),
    ).not.toThrow();
  });

  test('createMongoCursorReader executes aggregation queries and appends internal limit', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ category: 'lab', n: 2 })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.aggregate.mockReturnValueOnce(cursorMock);

    const dsConfig = {};

    const query = {
      collection: 'testCollection',
      aggregation: [{ $match: { status: 'active' } }],
    };

    const reader = await createMongoCursorReader(dsConfig, query, { limit: 5 });

    expect(collectionMock.aggregate).toHaveBeenCalledWith([
      { $match: { status: 'active' } },
      { $limit: 5 },
    ]);
    await expect(reader.columns).toEqual(['category', 'n']);
    await expect(reader.readNextChunk()).resolves.toEqual([
      { category: 'lab', n: 2 },
    ]);
    await expect(reader.readNextChunk()).resolves.toEqual([]);
    await reader.close();
  });

  test('createMongoCursorReader rejects disallowed aggregation write stages', async () => {
    const { createMongoCursorReader } = await loadMongoModule();

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [{ $match: { status: 'active' } }, { $merge: 'sink' }],
        },
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
      message: 'Mongo FDA aggregation stage $merge is not allowed',
    });
  });

  test('createMongoCursorReader accepts stages not previously in the blacklist', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const facetCursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ grouped: [] })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.aggregate.mockReturnValueOnce(facetCursorMock);

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [
            { $facet: { grouped: [{ $group: { _id: '$status' } }] } },
          ],
        },
      ),
    ).resolves.toBeDefined();

    const bucketCursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ _id: 0 })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.aggregate.mockReturnValueOnce(bucketCursorMock);

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [
            { $bucket: { groupBy: '$score', boundaries: [0, 50, 100] } },
          ],
        },
      ),
    ).resolves.toBeDefined();

    const sampleCursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ id: 1 })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.aggregate.mockReturnValueOnce(sampleCursorMock);

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [{ $sample: { size: 10 } }],
        },
      ),
    ).resolves.toBeDefined();
  });

  test('createMongoCursorReader rejects cross-collection aggregation stages', async () => {
    const { createMongoCursorReader } = await loadMongoModule();

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [
            {
              $lookup: {
                from: 'otherCollection',
                localField: 'id',
                foreignField: 'id',
                as: 'joined',
              },
            },
          ],
        },
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
      message: 'Mongo FDA aggregation stage $lookup is not allowed',
    });
  });

  test('createMongoCursorReader rejects administrative/introspection aggregation stages', async () => {
    const { createMongoCursorReader } = await loadMongoModule();

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [{ $indexStats: {} }],
        },
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
      message: 'Mongo FDA aggregation stage $indexStats is not allowed',
    });
  });

  test('createMongoCursorReader rejects a $lookup nested inside a $facet sub-pipeline', async () => {
    const { createMongoCursorReader } = await loadMongoModule();

    await expect(
      createMongoCursorReader(
        {},
        {
          collection: 'testCollection',
          aggregation: [
            {
              $facet: {
                joined: [
                  {
                    $lookup: {
                      from: 'otherCollection',
                      localField: 'id',
                      foreignField: 'id',
                      as: 'joined',
                    },
                  },
                ],
              },
            },
          ],
        },
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
      message: 'Mongo FDA aggregation stage $lookup is not allowed',
    });
  });

  test('createMongoCursorReader throws error when neither filter nor aggregation defined', async () => {
    const { createMongoCursorReader } = await loadMongoModule();

    const dsConfig = {};

    const query = {
      collection: 'testCollection',
      // no filter or aggregation
    };

    await expect(
      createMongoCursorReader(dsConfig, query),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
      message: 'Mongo query must define either filter or aggregation',
    });
  });

  test('createMongoCursorReader accepts empty filter with dot notation projection', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ device: { name: 'sensor-x' }, status: 'ok' })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };

    collectionMock.find.mockReturnValueOnce(cursorMock);

    const reader = await createMongoCursorReader(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      {
        collection: 'events',
        filter: {},
        projection: { 'device.name': 1, status: 1 },
      },
    );

    await expect(reader.readNextChunk()).resolves.toEqual([
      { 'device.name': 'sensor-x', status: 'ok' },
    ]);

    expect(collectionMock.find).toHaveBeenCalledWith(
      {},
      { projection: { 'device.name': 1, status: 1 } },
    );

    await reader.close();
  });

  test('createMongoCursorReader reads rows in chunks and closes resources', async () => {
    const { createMongoCursorReader, collectionMock, clientMock } =
      await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ device: 'dev-1', status: 'ok' })
        .mockResolvedValueOnce({ device: 'dev-2', status: 'warn' })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };

    collectionMock.find.mockReturnValueOnce(cursorMock);

    const reader = await createMongoCursorReader(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      {
        collection: 'events',
        filter: { status: 'active' },
        projection: { device: 1, status: 1 },
      },
      { chunkSize: 2 },
    );

    await expect(reader.columns).toEqual(['device', 'status']);
    await expect(reader.readNextChunk()).resolves.toEqual([
      { device: 'dev-1', status: 'ok' },
      { device: 'dev-2', status: 'warn' },
    ]);
    await expect(reader.readNextChunk()).resolves.toEqual([]);

    await reader.close();

    expect(collectionMock.find).toHaveBeenCalledWith(
      { status: 'active' },
      { projection: { device: 1, status: 1 } },
    );
    expect(cursorMock.close).toHaveBeenCalled();
    expect(clientMock.close).toHaveBeenCalled();
  });

  test('createMongoCursorReader takes the column set from the final aggregation stage', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ status: 'ok', total: 2 })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };

    collectionMock.aggregate.mockReturnValueOnce(cursorMock);

    const reader = await createMongoCursorReader(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      {
        collection: 'events',
        aggregation: [
          { $group: { _id: '$status', total: { $sum: 1 } } },
          { $project: { _id: 0, status: '$_id', total: 1 } },
        ],
      },
    );

    // The declared output columns win over the keys of the first sampled document
    expect(reader.columns).toEqual(['status', 'total']);
    await expect(reader.readNextChunk()).resolves.toEqual([
      { status: 'ok', total: 2 },
    ]);

    await reader.close();
  });

  test('createMongoCursorReader samples the first document when the query declares no columns', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ _id: 'id-1', device: 'dev-1' })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };

    collectionMock.find.mockReturnValueOnce(cursorMock);

    const reader = await createMongoCursorReader(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      { collection: 'events', filter: {} },
    );

    expect(reader.columns).toEqual(['device']);

    await reader.close();
  });

  test('createMongoCursorReader keeps a null $group key as a column', async () => {
    const { createMongoCursorReader, collectionMock } = await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ _id: null, total: 7 })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };

    collectionMock.aggregate.mockReturnValueOnce(cursorMock);

    const reader = await createMongoCursorReader(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      {
        collection: 'events',
        aggregation: [{ $group: { _id: null, total: { $sum: 1 } } }],
      },
    );

    expect(reader.columns).toEqual(['_id', 'total']);

    await reader.close();
  });

  test('updateFDASchema stores the schema and removes it when empty', async () => {
    const { updateFDASchema, collectionMock } = await loadMongoModule();

    const schema = [{ name: 'device', type: 'VARCHAR' }];
    await updateFDASchema('svc', 'fda1', '/servicepath', schema);

    expect(collectionMock.updateOne).toHaveBeenCalledWith(
      { service: 'svc', fdaId: 'fda1', servicePath: '/servicepath' },
      { $set: { schema } },
    );

    await updateFDASchema('svc', 'fda1', '/servicepath', []);

    expect(collectionMock.updateOne).toHaveBeenLastCalledWith(
      { service: 'svc', fdaId: 'fda1', servicePath: '/servicepath' },
      { $unset: { schema: '' } },
    );
  });

  test('runMongoQuery drains the cursor into a single array and closes it', async () => {
    const { runMongoQuery, collectionMock, clientMock } =
      await loadMongoModule();

    const cursorMock = {
      next: jest
        .fn()
        .mockResolvedValueOnce({ device: 'dev-1', status: 'ok' })
        .mockResolvedValueOnce({ device: 'dev-2', status: 'warn' })
        .mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.find.mockReturnValueOnce(cursorMock);

    const rows = await runMongoQuery(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      {
        collection: 'events',
        filter: { status: 'active' },
        projection: { device: 1, status: 1 },
      },
    );

    expect(rows).toEqual([
      { device: 'dev-1', status: 'ok' },
      { device: 'dev-2', status: 'warn' },
    ]);
    expect(cursorMock.close).toHaveBeenCalled();
    expect(clientMock.close).toHaveBeenCalled();
  });

  test('runMongoQuery returns an empty array and still closes the client when there are no matches', async () => {
    const { runMongoQuery, collectionMock, clientMock } =
      await loadMongoModule();

    const cursorMock = {
      next: jest.fn().mockResolvedValueOnce(null),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.find.mockReturnValueOnce(cursorMock);

    const rows = await runMongoQuery(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      { collection: 'events', filter: { status: 'missing' } },
    );

    expect(rows).toEqual([]);
    expect(clientMock.close).toHaveBeenCalled();
  });

  test('validateMongoQuery fetches at most one row and closes the client', async () => {
    const { validateMongoQuery, collectionMock, clientMock } =
      await loadMongoModule();

    const cursorMock = {
      next: jest.fn().mockResolvedValueOnce({ device: 'dev-1' }),
      close: jest.fn().mockResolvedValue(undefined),
    };
    collectionMock.find.mockReturnValueOnce(cursorMock);

    await validateMongoQuery(
      { uri: 'mongodb://mongo:27017', database: 'test-db' },
      { collection: 'events', filter: { status: 'active' } },
    );

    expect(collectionMock.find).toHaveBeenCalledWith(
      { status: 'active' },
      { limit: 1 },
    );
    expect(cursorMock.close).toHaveBeenCalled();
    expect(clientMock.close).toHaveBeenCalled();
  });

  test('validateMongoQuery propagates errors for an invalid contract', async () => {
    const { validateMongoQuery } = await loadMongoModule();

    await expect(
      validateMongoQuery(
        { uri: 'mongodb://mongo:27017', database: 'test-db' },
        { collection: 'events' },
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });
  });
});
