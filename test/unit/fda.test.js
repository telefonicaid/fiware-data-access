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
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  jest,
  test,
} from '@jest/globals';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { FDAError } from '../../src/lib/fdaError.js';
import { runWithLogger } from '../../src/lib/utils/logger.js';

const dbMocks = {
  runPreparedStatement: jest.fn(),
  runPreparedStatementStream: jest.fn(),
  getDBConnection: jest.fn(),
  releaseDBConnection: jest.fn(),
  toParquet: jest.fn(),
  copyQueryToParquet: jest.fn(),
  checkParams: jest.fn(),
  checkTimeRange: jest.fn((timeRange) => timeRange ?? undefined),
  validateDAParamBindings: jest.fn(),
  resolveDAParams: jest.fn(),
  validateDAQuery: jest.fn(),
  extractDate: jest.fn(),
  PARTITION_TYPES: ['day', 'week', 'month', 'year', 'none'],
  refreshIntervalPartitionCheck: jest.fn(),
};

const pgMocks = {
  uploadTable: jest.fn(),
  runPgQuery: jest.fn(),
  createPgCursorReader: jest.fn(),
  validatePostgresDatasourceConnection: jest.fn(),
  validatePostgresQuery: jest.fn(),
};

const awsMocks = {
  getS3Client: jest.fn(),
  newUpload: jest.fn(),
  getObjectBuffer: jest.fn(),
  dropFile: jest.fn(),
  dropFiles: jest.fn(),
  moveObject: jest.fn(),
  listObjects: jest.fn(),
  listObjectsWithSize: jest.fn(),
};

const mongoMocks = {
  createFDAMongo: jest.fn(),
  regenerateFDA: jest.fn(),
  countFDAsUsingDatasource: jest.fn(),
  retrieveFDAs: jest.fn(),
  retrieveFDA: jest.fn(),
  storeDA: jest.fn(),
  removeFDA: jest.fn(),
  retrieveDAs: jest.fn(),
  retrieveDA: jest.fn(),
  updateDA: jest.fn(),
  removeDA: jest.fn(),
  updateFDAStatus: jest.fn(),
  updateFDALastFetch: jest.fn(),
  updateFDASchema: jest.fn(),
  updateFDAStorage: jest.fn(),
  updateFDAFields: jest.fn(),
  claimFDAForFetch: jest.fn(),
  renewFetchLock: jest.fn().mockResolvedValue(true),
  releaseFetchLock: jest.fn().mockResolvedValue(undefined),
  claimFDAForDeletion: jest.fn(),
  claimFDADownload: jest.fn(),
  releaseFDADownload: jest.fn(),
  claimOnDemandRefresh: jest.fn(),
  releaseOnDemandRefresh: jest.fn(),
  createDatasource: jest.fn(),
  retrieveDatasources: jest.fn(),
  retrieveDatasource: jest.fn(),
  updateDatasource: jest.fn(),
  removeDatasource: jest.fn(),
  validateMongoDatasourceConnection: jest.fn(),
  createMongoCursorReader: jest.fn(),
  runMongoQuery: jest.fn(),
  validateMongoQuery: jest.fn(),
  assertAllowedMongoAggregationStage: jest.fn(),
};

const jobsMocks = {
  getAgenda: jest.fn(),
  keepAlive: jest.fn((_renew, _intervalMs, work) => work()),
};

await jest.unstable_mockModule('../../src/lib/jobs.js', () => ({
  getAgenda: jobsMocks.getAgenda,
  keepAlive: jobsMocks.keepAlive,
}));

await jest.unstable_mockModule('../../src/lib/utils/db.js', () => ({
  runPreparedStatement: dbMocks.runPreparedStatement,
  runPreparedStatementStream: dbMocks.runPreparedStatementStream,
  getDBConnection: dbMocks.getDBConnection,
  releaseDBConnection: dbMocks.releaseDBConnection,
  toParquet: dbMocks.toParquet,
  copyQueryToParquet: dbMocks.copyQueryToParquet,
  checkParams: dbMocks.checkParams,
  checkTimeRange: dbMocks.checkTimeRange,
  validateDAParamBindings: dbMocks.validateDAParamBindings,
  resolveDAParams: dbMocks.resolveDAParams,
  validateDAQuery: dbMocks.validateDAQuery,
  extractDate: dbMocks.extractDate,
  PARTITION_TYPES: dbMocks.PARTITION_TYPES,
  refreshIntervalPartitionCheck: dbMocks.refreshIntervalPartitionCheck,
  listObjectsWithSize: awsMocks.listObjectsWithSize,
}));

await jest.unstable_mockModule('../../src/lib/utils/pg.js', () => ({
  uploadTable: pgMocks.uploadTable,
  runPgQuery: pgMocks.runPgQuery,
  createPgCursorReader: pgMocks.createPgCursorReader,
  validatePostgresDatasourceConnection:
    pgMocks.validatePostgresDatasourceConnection,
  validatePostgresQuery: pgMocks.validatePostgresQuery,
}));

await jest.unstable_mockModule('../../src/lib/utils/aws.js', () => ({
  getS3Client: awsMocks.getS3Client,
  newUpload: awsMocks.newUpload,
  getObjectBuffer: awsMocks.getObjectBuffer,
  dropFile: awsMocks.dropFile,
  dropFiles: awsMocks.dropFiles,
  moveObject: awsMocks.moveObject,
  listObjects: awsMocks.listObjects,
  listObjectsWithSize: awsMocks.listObjectsWithSize,
}));

await jest.unstable_mockModule('../../src/lib/utils/mongo.js', () => ({
  createFDAMongo: mongoMocks.createFDAMongo,
  regenerateFDA: mongoMocks.regenerateFDA,
  countFDAsUsingDatasource: mongoMocks.countFDAsUsingDatasource,
  retrieveFDAs: mongoMocks.retrieveFDAs,
  retrieveFDA: mongoMocks.retrieveFDA,
  storeDA: mongoMocks.storeDA,
  removeFDA: mongoMocks.removeFDA,
  retrieveDAs: mongoMocks.retrieveDAs,
  retrieveDA: mongoMocks.retrieveDA,
  updateDA: mongoMocks.updateDA,
  removeDA: mongoMocks.removeDA,
  updateFDAStatus: mongoMocks.updateFDAStatus,
  updateFDALastFetch: mongoMocks.updateFDALastFetch,
  updateFDASchema: mongoMocks.updateFDASchema,
  updateFDAStorage: mongoMocks.updateFDAStorage,
  updateFDAFields: mongoMocks.updateFDAFields,
  claimFDAForFetch: mongoMocks.claimFDAForFetch,
  renewFetchLock: mongoMocks.renewFetchLock,
  releaseFetchLock: mongoMocks.releaseFetchLock,
  claimFDAForDeletion: mongoMocks.claimFDAForDeletion,
  claimFDADownload: mongoMocks.claimFDADownload,
  releaseFDADownload: mongoMocks.releaseFDADownload,
  claimOnDemandRefresh: mongoMocks.claimOnDemandRefresh,
  releaseOnDemandRefresh: mongoMocks.releaseOnDemandRefresh,
  createDatasource: mongoMocks.createDatasource,
  retrieveDatasources: mongoMocks.retrieveDatasources,
  retrieveDatasource: mongoMocks.retrieveDatasource,
  updateDatasource: mongoMocks.updateDatasource,
  removeDatasource: mongoMocks.removeDatasource,
  validateMongoDatasourceConnection:
    mongoMocks.validateMongoDatasourceConnection,
  createMongoCursorReader: mongoMocks.createMongoCursorReader,
  runMongoQuery: mongoMocks.runMongoQuery,
  validateMongoQuery: mongoMocks.validateMongoQuery,
  assertAllowedMongoAggregationStage:
    mongoMocks.assertAllowedMongoAggregationStage,
}));

await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
  config: {
    roles: {
      syncQueries: true,
    },
    freshQueries: {
      maxConcurrent: 2,
    },
    onDemand: {
      waitTimeoutMs: 1000,
      pollIntervalMs: 1,
      retryBackoffMs: 60000,
    },
    objstg: {
      protocol: 'http',
      endpoint: 'minio:9000',
      usr: 'user',
      pass: 'pass',
    },
  },
}));

const {
  executeQuery,
  executeQueryStream,
  createDA,
  createDatasourceForService,
  updateDatasourceForService,
  deleteDatasourceForService,
  uploadFDA,
  processUploadFDAJob,
  fetchFDA,
  putFDA,
  getFDA,
  getStoredFDA,
  processFDAAsync,
  measureFDAStorage,
  deleteFDA,
  deleteDA,
  getDA,
  putDA,
  getFDAs,
  validateMongoFDAContract,
  cleanPartition,
  getPartitionStart,
} = await import('../../src/lib/fda.js');

function createReqRes() {
  const reqHandlers = {};

  const req = {
    on: jest.fn((event, callback) => {
      reqHandlers[event] = callback;
    }),
  };

  const res = {
    setHeader: jest.fn(),
    removeHeader: jest.fn(),
    write: jest.fn().mockReturnValue(true),
    once: jest.fn((event, callback) => {
      if (event === 'drain') {
        callback();
      }
    }),
    end: jest.fn(),
  };

  return { req, res, reqHandlers };
}

async function loadFdaModule() {
  jest.resetModules();

  const mod = await import('../../src/lib/fda.js');
  return mod;
}

describe('FDA download restrictions', () => {
  const variants = [
    ['fresh DA JSON', executeQuery, 'da1'],
    ['fresh DA stream', executeQueryStream, 'da1'],
    ['fresh defaultDataAccess JSON', executeQuery, 'defaultDataAccess'],
    ['fresh defaultDataAccess stream', executeQueryStream, 'defaultDataAccess'],
  ];
  let fda;

  beforeEach(() => {
    jest.clearAllMocks();
    mongoMocks.claimFDADownload.mockReset().mockResolvedValue(undefined);
    mongoMocks.releaseFDADownload.mockReset().mockResolvedValue(undefined);
    dbMocks.resolveDAParams.mockReset().mockImplementation((params) => params);
    fda = {
      service: 'svc',
      servicePath: '/servicepath',
      fdaId: 'limited',
      visibility: 'public',
      query: 'SELECT 1 AS id',
      lastFetch: new Date(),
      downloadPolicy: { maxDownloads: 5 },
      downloadsUsed: 0,
    };
    mongoMocks.retrieveFDA.mockImplementation(() => fda);
    mongoMocks.retrieveDA.mockResolvedValue({ query: 'SELECT id', params: [] });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      type: 'postgres',
      config: {},
    });
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.runPreparedStatement.mockResolvedValue([{ id: 1 }]);
    pgMocks.runPgQuery.mockResolvedValue([{ id: 1 }]);
    pgMocks.createPgCursorReader.mockResolvedValue({
      readNextChunk: jest.fn().mockResolvedValue([]),
      close: jest.fn(),
    });
    dbMocks.runPreparedStatementStream.mockResolvedValue({
      stream: {
        columnNames: () => ['id'],
        fetchChunk: () => ({ rowCount: 0 }),
      },
      close: jest.fn(),
    });
  });

  afterEach(() => {
    mongoMocks.claimFDADownload.mockReset();
    dbMocks.resolveDAParams.mockReset();
  });

  function queryArgs(daId = 'da1') {
    return {
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      params: { fdaId: 'limited', daId },
      ...createReqRes(),
    };
  }

  test.each(variants)(
    '%s reserves exactly once',
    async (name, execute, daId) => {
      fda.cached = false;
      await execute(queryArgs(daId));
      expect(mongoMocks.claimFDADownload).toHaveBeenCalledTimes(1);
      expect(mongoMocks.claimFDADownload).toHaveBeenCalledWith(fda);
      expect(mongoMocks.releaseFDADownload).not.toHaveBeenCalled();
    },
  );

  test.each(variants)(
    '%s gives the download back when the datasource query fails',
    async (name, execute, daId) => {
      fda.cached = false;
      pgMocks.runPgQuery.mockRejectedValue(new Error('pg down'));
      pgMocks.createPgCursorReader.mockRejectedValue(new Error('pg down'));
      const args = queryArgs(daId);

      await expect(execute(args)).rejects.toThrow('pg down');

      expect(mongoMocks.claimFDADownload).toHaveBeenCalledTimes(1);
      expect(mongoMocks.releaseFDADownload).toHaveBeenCalledTimes(1);
      expect(mongoMocks.releaseFDADownload).toHaveBeenCalledWith(fda);
      expect(args.res.write).not.toHaveBeenCalled();
    },
  );

  function mockStreamChunks(kind, firstChunk) {
    const error = new Error('conversion failed');
    if (kind === 'fresh') {
      fda.cached = false;
      const readNextChunk = jest.fn();
      if (firstChunk) {
        readNextChunk.mockResolvedValueOnce(firstChunk);
      }
      readNextChunk.mockRejectedValue(error);
      pgMocks.createPgCursorReader.mockResolvedValue({
        readNextChunk,
        close: jest.fn(),
      });
      return error;
    }
    const fetchChunk = jest.fn();
    if (firstChunk) {
      fetchChunk.mockResolvedValueOnce({
        rowCount: firstChunk.length,
        getRows: () => firstChunk.map((row) => [row.id]),
      });
    }
    fetchChunk.mockRejectedValue(error);
    dbMocks.runPreparedStatementStream.mockResolvedValue({
      stream: { columnNames: () => ['id'], fetchChunk },
      close: jest.fn(),
    });
    return error;
  }

  test.each(['cached', 'fresh'])(
    '%s stream gives the download back when it fails before sending data',
    async (kind) => {
      const error = mockStreamChunks(kind);
      const args = queryArgs();

      await expect(executeQueryStream(args)).rejects.toBe(error);

      expect(mongoMocks.releaseFDADownload).toHaveBeenCalledTimes(1);
      expect(mongoMocks.releaseFDADownload).toHaveBeenCalledWith(fda);
      expect(args.res.write).not.toHaveBeenCalled();
    },
  );

  test.each(['cached', 'fresh'])(
    '%s stream keeps the download when it fails after sending data',
    async (kind) => {
      const error = mockStreamChunks(kind, [{ id: 1 }]);
      const args = queryArgs();
      args.res.write.mockImplementation(() => {
        args.res.headersSent = true;
        return true;
      });

      await expect(executeQueryStream(args)).rejects.toBe(error);

      expect(args.res.write).toHaveBeenCalled();
      expect(mongoMocks.releaseFDADownload).not.toHaveBeenCalled();
    },
  );

  test.each(variants)(
    '%s rejects before executing when the quota is exhausted',
    async (name, execute, daId) => {
      fda.cached = false;
      mongoMocks.claimFDADownload.mockRejectedValue(
        new FDAError(410, 'DownloadLimitReached', 'exhausted'),
      );
      const args = queryArgs(daId);
      await expect(execute(args)).rejects.toMatchObject({
        status: 410,
        type: 'DownloadLimitReached',
      });
      expect(dbMocks.runPreparedStatement).not.toHaveBeenCalled();
      expect(dbMocks.runPreparedStatementStream).not.toHaveBeenCalled();
      expect(pgMocks.runPgQuery).not.toHaveBeenCalled();
      expect(pgMocks.createPgCursorReader).not.toHaveBeenCalled();
      expect(args.res.write).not.toHaveBeenCalled();
      expect(mongoMocks.releaseFDADownload).not.toHaveBeenCalled();
    },
  );

  test.each([
    ['cached JSON', executeQuery, 'runPreparedStatement'],
    ['cached stream', executeQueryStream, 'runPreparedStatementStream'],
  ])(
    '%s delegates restrictions without duplicate reads',
    async (name, execute, method) => {
      await execute(queryArgs());

      expect(dbMocks[method]).toHaveBeenCalledTimes(1);
      expect(mongoMocks.retrieveFDA).toHaveBeenCalledTimes(1);
      expect(mongoMocks.retrieveDA).not.toHaveBeenCalled();
      expect(dbMocks.resolveDAParams).not.toHaveBeenCalled();
      expect(mongoMocks.claimFDADownload).not.toHaveBeenCalled();
    },
  );

  test('invalid fresh DA parameters do not reserve a download', async () => {
    dbMocks.resolveDAParams.mockImplementation(() => {
      throw new FDAError(400, 'InvalidParam', 'invalid');
    });
    fda.cached = false;
    await expect(executeQuery(queryArgs())).rejects.toMatchObject({
      status: 400,
    });
    expect(mongoMocks.claimFDADownload).not.toHaveBeenCalled();
  });

  test('metadata remains readable after exhaustion without consuming quota', async () => {
    fda.downloadsUsed = 5;
    const metadata = await getFDA('svc', 'limited', 'public', '/servicepath');
    expect(metadata).toMatchObject({
      maxDownloads: 5,
      downloadsUsed: 5,
      remainingDownloads: 0,
      downloadStatus: 'exhausted',
    });
    expect(metadata.downloadPolicy).toBeUndefined();
    expect(mongoMocks.claimFDADownload).not.toHaveBeenCalled();
  });

  test('creation rejects an invalid policy before provisioning data', async () => {
    await expect(
      fetchFDA({
        fdaId: 'limited',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: '',
        refreshPolicy: {},
        objStgConf: {},
        defaultDataAccessEnabled: true,
        cached: true,
        datasourceId: 'default',
        validationMode: 'strict',
        downloadOptions: { maxDownloads: 0 },
      }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidDownloadPolicy' });
    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
  });
});

describe('fda fresh query execution', () => {
  beforeEach(() => {
    jest.clearAllMocks();

    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id WHERE id = $id',
      params: { id: { type: 'number' } },
    });
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1 AS id;',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
    });

    dbMocks.resolveDAParams.mockImplementation((params) => params);
    pgMocks.runPgQuery.mockResolvedValue([{ id: 1 }]);
  });

  test('builds and executes fresh query with positional parameters', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id WHERE id = $id OR id > $id ORDER BY id',
      params: { id: { type: 'number' } },
    });
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 7::bigint AS id;',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    dbMocks.resolveDAParams.mockReturnValue({ id: 7 });
    pgMocks.runPgQuery.mockResolvedValue([{ id: 7n }]);

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA', id: 7 },
    });

    expect(pgMocks.runPgQuery).toHaveBeenCalledWith(
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      'SELECT id FROM (SELECT 7::bigint AS id) AS fda_source WHERE id = $1 OR id > $1 ORDER BY id',
      [7],
    );
    expect(rows).toEqual([{ id: 7 }]);
  });

  test('serializes Date values as ISO strings in fresh JSON results', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id',
      params: {},
    });

    pgMocks.runPgQuery.mockResolvedValue([
      { date: new Date('2026-04-08T10:11:12.000Z'), count: 1n },
    ]);

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
    });

    expect(rows).toEqual([{ date: '2026-04-08T10:11:12.000Z', count: 1 }]);
  });

  test('executes FDA direct fresh query against PostgreSQL source', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 7::bigint AS id;',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.runPgQuery.mockResolvedValue([{ id: 7n }]);

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
    });

    expect(pgMocks.runPgQuery).toHaveBeenCalledWith(
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      'SELECT 7::bigint AS id',
      [],
    );
    expect(rows).toEqual([{ id: 7 }]);
  });

  test('executes FDA direct fresh query against MongoDB source', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: { collection: 'events', filter: { site: 'lab' } },
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'mongo-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });
    mongoMocks.runMongoQuery.mockResolvedValue([
      { device: 'sensor-a', reading: 21.5 },
    ]);

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaMongo', daId: 'defaultDataAccess' },
    });

    expect(mongoMocks.runMongoQuery).toHaveBeenCalledWith(
      { uri: 'mongodb://mongo:27017', database: 'svc' },
      { collection: 'events', filter: { site: 'lab' } },
    );
    expect(pgMocks.runPgQuery).not.toHaveBeenCalled();
    expect(rows).toEqual([{ device: 'sensor-a', reading: 21.5 }]);
  });

  test('rejects custom DAs on only-fresh MongoDB FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: { collection: 'events', filter: { site: 'lab' } },
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'mongo-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaMongo', daId: 'daA' },
      }),
    ).rejects.toMatchObject({ status: 409, type: 'FDAOnlyFresh' });
    expect(mongoMocks.runMongoQuery).not.toHaveBeenCalled();
  });

  test('runs cached FDAs through DuckDB even for defaultDataAccess', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: true,
      lastFetch: new Date(),
      datasourceId: 'default',
    });
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.runPreparedStatement.mockResolvedValue([{ id: 1 }]);

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
    });

    expect(rows).toEqual([{ id: 1 }]);
    expect(pgMocks.runPgQuery).not.toHaveBeenCalled();
  });

  test('streams FDA direct fresh query rows and handles backpressure', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([{ total: 12n }])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 12::bigint AS total;',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    res.write.mockReturnValueOnce(false).mockReturnValueOnce(true);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
      req,
      res,
      format: 'ndjson',
    });

    expect(pgMocks.createPgCursorReader).toHaveBeenCalledWith(
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      'SELECT 12::bigint AS total',
      [],
      250,
      { sqlDump: false },
    );
    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Type',
      'application/x-ndjson',
    );
  });

  test('streams a fresh PostgreSQL query as a SQL dump with the described column types', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      columns: [
        { name: 'id', type: 'integer' },
        { name: 'ts', type: 'timestamp with time zone' },
      ],
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([['1', '2020-08-17 18:25:28+00']])
        .mockResolvedValueOnce([['2', null]])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT id, ts FROM events',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
      req,
      res,
      format: 'sql',
      sqlOptions: { hypertableColumn: 'ts', format: 'insert' },
    });

    expect(pgMocks.createPgCursorReader).toHaveBeenCalledWith(
      expect.any(Object),
      'SELECT id, ts FROM events',
      [],
      250,
      { sqlDump: true },
    );
    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Type',
      'application/sql; charset=utf-8',
    );
    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Disposition',
      'attachment; filename="results.sql"',
    );

    const dump = res.write.mock.calls.map(([chunk]) => chunk).join('');
    expect(dump).toContain(
      'CREATE TABLE "fdaA" (\n    "id" integer,\n    "ts" timestamp with time zone\n);',
    );
    expect(dump).toContain(
      `SELECT create_hypertable('"fdaA"', by_range('ts'));`,
    );
    expect(dump).toContain(
      `INSERT INTO "fdaA" ("id", "ts") VALUES\n('1', '2020-08-17 18:25:28+00');\n`,
    );
    expect(dump).toContain(
      `INSERT INTO "fdaA" ("id", "ts") VALUES\n('2', NULL);\n`,
    );
    expect(dump.endsWith('\nCOMMIT;\n')).toBe(true);
    expect(mongoMocks.claimFDADownload).toHaveBeenCalledTimes(1);
    expect(mongoMocks.releaseFDADownload).not.toHaveBeenCalled();
    expect(cursorReader.close).toHaveBeenCalled();
  });

  test('names the SQL dump table after the FDA and DA unless sqlTable and sqlSchema are given', async () => {
    const cursorReader = () => ({
      columns: [{ name: 'id', type: 'integer' }],
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([['1']])
        .mockResolvedValue([]),
      close: jest.fn().mockResolvedValue(undefined),
    });
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT id FROM events',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id',
      params: [],
    });

    const defaultNamed = createReqRes();
    pgMocks.createPgCursorReader.mockResolvedValueOnce(cursorReader());
    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daB' },
      req: defaultNamed.req,
      res: defaultNamed.res,
      format: 'sql',
      sqlOptions: { format: 'copy' },
    });
    const defaultDump = defaultNamed.res.write.mock.calls
      .map(([chunk]) => chunk)
      .join('');
    expect(defaultDump).toContain(
      'COPY "fdaA_daB" ("id") FROM stdin;\n1\n\\.\n\nCOMMIT;\n',
    );

    const customNamed = createReqRes();
    pgMocks.createPgCursorReader.mockResolvedValueOnce(cursorReader());
    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daB' },
      req: customNamed.req,
      res: customNamed.res,
      format: 'sql',
      sqlOptions: { table: 'backup', schema: 'archive', format: 'copy' },
    });
    const customDump = customNamed.res.write.mock.calls
      .map(([chunk]) => chunk)
      .join('');
    expect(customDump).toContain('CREATE SCHEMA IF NOT EXISTS "archive";');
    expect(customDump).toContain('COPY "archive"."backup" ("id") FROM stdin;');
  });

  test('rejects SQL output for cached FDAs without opening a source or claiming a download', async () => {
    const { req, res } = createReqRes();
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: true,
      lastFetch: new Date(),
      datasourceId: 'default',
    });

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
        req,
        res,
        format: 'sql',
        sqlOptions: { format: 'insert' },
      }),
    ).rejects.toMatchObject({ status: 400, type: 'UnsupportedOutputType' });

    expect(dbMocks.getDBConnection).not.toHaveBeenCalled();
    expect(mongoMocks.claimFDADownload).not.toHaveBeenCalled();
    expect(res.write).not.toHaveBeenCalled();
  });

  test('rejects SQL output for only-fresh MongoDB FDAs before claiming a download', async () => {
    const { req, res } = createReqRes();
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: { collection: 'events', filter: {} },
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'mongo-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaMongo', daId: 'defaultDataAccess' },
        req,
        res,
        format: 'sql',
        sqlOptions: { format: 'insert' },
      }),
    ).rejects.toMatchObject({ status: 400, type: 'UnsupportedOutputType' });

    expect(mongoMocks.claimFDADownload).not.toHaveBeenCalled();
    expect(mongoMocks.createMongoCursorReader).not.toHaveBeenCalled();
  });

  test('gives the download back when the sqlHypertable column is not returned by the query', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      columns: [{ name: 'id', type: 'integer' }],
      readNextChunk: jest.fn(),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT id FROM events',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
        req,
        res,
        format: 'sql',
        sqlOptions: { hypertableColumn: 'ts', format: 'insert' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'BadRequest',
      message: 'sqlHypertable column "ts" is not returned by the query.',
    });

    expect(res.write).not.toHaveBeenCalled();
    expect(mongoMocks.releaseFDADownload).toHaveBeenCalledTimes(1);
    expect(cursorReader.close).toHaveBeenCalled();
  });

  test('writes nothing and gives the download back when the first SQL dump chunk fails', async () => {
    const { req, res } = createReqRes();
    const error = new Error('division by zero');
    const cursorReader = {
      columns: [{ name: 'id', type: 'integer' }],
      readNextChunk: jest.fn().mockRejectedValue(error),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1 / 0 AS id',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
        req,
        res,
        format: 'sql',
        sqlOptions: { format: 'insert' },
      }),
    ).rejects.toBe(error);

    expect(res.write).not.toHaveBeenCalled();
    expect(res.removeHeader).toHaveBeenCalledWith('Content-Type');
    expect(res.removeHeader).toHaveBeenCalledWith('Content-Disposition');
    expect(mongoMocks.releaseFDADownload).toHaveBeenCalledTimes(1);
    expect(cursorReader.close).toHaveBeenCalled();
  });

  test('streams FDA direct fresh query rows from MongoDB', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([{ device: 'sensor-a', status: 'ok' }])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: { collection: 'events', filter: { site: 'lab' } },
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'mongo-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });
    mongoMocks.createMongoCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaMongo', daId: 'defaultDataAccess' },
      req,
      res,
      format: 'ndjson',
    });

    expect(mongoMocks.createMongoCursorReader).toHaveBeenCalledWith(
      { uri: 'mongodb://mongo:27017', database: 'svc' },
      { collection: 'events', filter: { site: 'lab' } },
    );
    expect(pgMocks.createPgCursorReader).not.toHaveBeenCalled();
    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Type',
      'application/x-ndjson',
    );
  });

  test('releases fresh slot when createFreshRowSource fails to create cursor', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
    });
    pgMocks.createPgCursorReader.mockRejectedValueOnce(
      new Error('pg connection refused'),
    );

    const { req, res } = createReqRes();

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
        req,
        res,
        format: 'ndjson',
      }),
    ).rejects.toThrow('pg connection refused');
  });

  test('rejects fresh FDA queries for unsupported datasource types', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'legacy-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'legacy-ds',
      type: 'mysql',
      config: {},
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'UnsupportedDatasourceType',
    });
  });

  test('closes direct FDA fresh cursor when request close event is triggered', async () => {
    const { req, res, reqHandlers } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([{ id: 1 }])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 1 AS id',
      visibility: 'private',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'default',
    });
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'defaultDataAccess' },
      req,
      res,
      format: 'ndjson',
    });

    await reqHandlers.close?.();

    expect(cursorReader.close).toHaveBeenCalled();
  });

  test('throws DaNotFound when DA does not exist', async () => {
    mongoMocks.retrieveDA.mockResolvedValue(undefined);

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'missing' },
      }),
    ).rejects.toMatchObject({ status: 404, type: 'DaNotFound' });
  });

  test('throws FDANotFound when FDA does not exist', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(undefined);
    mongoMocks.retrieveFDAs.mockResolvedValue([]);

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'missing', daId: 'daA' },
      }),
    ).rejects.toMatchObject({ status: 404, type: 'FDANotFound' });
  });

  test('rejects DA queries that start with FROM', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'FROM users',
      params: {},
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
      }),
    ).rejects.toThrow('DA query must not include FROM clause at start');
  });

  test('rejects DA queries not starting with SELECT', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'UPDATE users SET x = 1',
      params: {},
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
      }),
    ).rejects.toThrow(
      'Fresh query mode requires DA query to start with SELECT',
    );
  });

  test('rejects DA queries with empty projection', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT WHERE id = 1',
      params: {},
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
      }),
    ).rejects.toThrow('DA query must contain a SELECT projection');
  });

  test('rejects DA projections that include FROM', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id FROM users WHERE id = 1',
      params: {},
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
      }),
    ).rejects.toThrow(
      'DA query must not include FROM clause. It is managed internally',
    );
  });

  test('throws InvalidQueryParam when a named param is missing', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      query: 'SELECT id WHERE id = $id AND city = $city',
      params: {},
    });
    dbMocks.resolveDAParams.mockReturnValue({ id: 1 });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidQueryParam' });
  });

  test('rethrows FDAError instances from Postgres layer', async () => {
    const pgError = new FDAError(500, 'PostgresServerError', 'db failed');
    pgMocks.runPgQuery.mockRejectedValue(pgError);

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      }),
    ).rejects.toBe(pgError);
  });

  test('rejects query execution when requested visibility does not match FDA visibility', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      query: 'SELECT 7::bigint AS id;',
      visibility: 'public',
      servicePath: '/servicepath',
    });

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
      }),
    ).rejects.toMatchObject({ status: 403, type: 'VisibilityMismatch' });
  });

  test('streams NDJSON rows and handles backpressure', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([{ total: 12n }])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    res.write.mockReturnValueOnce(false).mockReturnValueOnce(true);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      req,
      res,
    });

    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Type',
      'application/x-ndjson',
    );
    expect(res.write).toHaveBeenCalledWith('{"total":12}\n');
    expect(res.once).toHaveBeenCalledWith('drain', expect.any(Function));
    expect(cursorReader.close).toHaveBeenCalledTimes(1);
    expect(res.end).toHaveBeenCalledTimes(1);
  });

  test('serializes Date values as ISO strings in fresh NDJSON stream', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([
          { date: new Date('2026-04-08T10:11:12.000Z'), count: 1n },
        ])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      req,
      res,
    });

    expect(res.write).toHaveBeenCalledWith(
      '{"date":"2026-04-08T10:11:12.000Z","count":1}\n',
    );
    expect(res.end).toHaveBeenCalledTimes(1);
  });

  test('streams CSV rows in fresh mode', async () => {
    const { req, res } = createReqRes();
    const cursorReader = {
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([
          { date: new Date('2026-04-08T10:11:12.000Z'), count: 1n },
        ])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      req,
      res,
      format: 'csv',
    });

    expect(res.setHeader).toHaveBeenCalledWith(
      'Content-Type',
      'text/csv; charset=utf-8',
    );
    expect(res.write).toHaveBeenNthCalledWith(1, 'date,count\n');
    expect(res.write).toHaveBeenNthCalledWith(
      2,
      '2026-04-08T10:11:12.000Z,1\n',
    );
    expect(res.end).toHaveBeenCalledTimes(1);
  });

  test('serializes null and undefined as empty fields in CSV stream', async () => {
    const { req, res } = createReqRes();
    const conn = {};
    const stream = {
      columnNames: jest.fn().mockReturnValue(['a', 'b', 'c']),
      fetchChunk: jest
        .fn()
        .mockResolvedValueOnce({
          rowCount: 1,
          getRows: () => [[null, undefined, 1n]],
        })
        .mockResolvedValueOnce({ rowCount: 0, getRows: () => [] }),
    };
    const close = jest.fn().mockResolvedValue(undefined);

    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatementStream.mockResolvedValue({ stream, close });
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
      req,
      res,
      format: 'csv',
    });

    expect(res.write).toHaveBeenNthCalledWith(1, 'a,b,c\n');
    expect(res.write).toHaveBeenNthCalledWith(2, ',,1\n');
    expect(close).toHaveBeenCalledTimes(1);
    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith(conn);
  });

  test('escapes CSV values and waits for drain when write returns false', async () => {
    const { req, res } = createReqRes();
    const conn = {};
    const stream = {
      columnNames: jest.fn().mockReturnValue(['txt']),
      fetchChunk: jest
        .fn()
        .mockResolvedValueOnce({
          rowCount: 1,
          getRows: () => [['a,b"c']],
        })
        .mockResolvedValueOnce({ rowCount: 0, getRows: () => [] }),
    };
    const close = jest.fn().mockResolvedValue(undefined);

    res.write.mockReturnValueOnce(false).mockReturnValue(true);
    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatementStream.mockResolvedValue({ stream, close });
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
      req,
      res,
      format: 'csv',
    });

    expect(res.once).toHaveBeenCalledWith('drain', expect.any(Function));
    expect(res.write).toHaveBeenNthCalledWith(2, '"a,b""c"\n');
    expect(close).toHaveBeenCalledTimes(1);
  });

  test('releases DB connection if stream initialization fails in CSV mode', async () => {
    const { req, res } = createReqRes();
    const conn = {};

    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatementStream.mockRejectedValue(
      new Error('stream init failed'),
    );
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA' },
        req,
        res,
        format: 'csv',
      }),
    ).rejects.toThrow('stream init failed');

    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith(conn);
  });

  test('closes cursor when request close event is triggered', async () => {
    const { req, res, reqHandlers } = createReqRes();
    const cursorReader = {
      readNextChunk: jest.fn().mockResolvedValue([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    pgMocks.createPgCursorReader.mockResolvedValue(cursorReader);

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
      req,
      res,
    });

    reqHandlers.close();
    await Promise.resolve();

    expect(cursorReader.close).toHaveBeenCalled();
  });

  test('rethrows FDAError from cursor creation', async () => {
    const { req, res } = createReqRes();
    const streamError = new FDAError(
      500,
      'PostgresServerError',
      'stream failed',
    );
    pgMocks.createPgCursorReader.mockRejectedValue(streamError);

    await expect(
      executeQueryStream({
        service: 'svc',
        visibility: 'private',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaA', daId: 'daA', id: 1 },
        req,
        res,
      }),
    ).rejects.toBe(streamError);
  });

  test('serializes DuckDB timestamp micros in non-fresh NDJSON stream', async () => {
    const { req, res } = createReqRes();
    const conn = {};
    const stream = {
      columnNames: jest.fn().mockReturnValue(['date', 'count']),
      fetchChunk: jest
        .fn()
        .mockResolvedValueOnce({
          rowCount: 1,
          getRows: () => [[{ micros: 1700524800000000 }, 1n]],
        })
        .mockResolvedValueOnce({ rowCount: 0, getRows: () => [] }),
    };
    const close = jest.fn().mockResolvedValue(undefined);

    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatementStream.mockResolvedValue({ stream, close });
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
      req,
      res,
    });

    expect(res.write).toHaveBeenCalledWith(
      '{"date":"2023-11-21T00:00:00.000Z","count":1}\n',
    );
    expect(close).toHaveBeenCalledTimes(1);
    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith(conn);
  });

  test('serializes DuckDB timestamp micros in non-fresh CSV stream', async () => {
    const { req, res } = createReqRes();
    const conn = {};
    const stream = {
      columnNames: jest.fn().mockReturnValue(['date']),
      fetchChunk: jest
        .fn()
        .mockResolvedValueOnce({
          rowCount: 1,
          getRows: () => [[{ micros: 1700524800000000 }]],
        })
        .mockResolvedValueOnce({ rowCount: 0, getRows: () => [] }),
    };
    const close = jest.fn().mockResolvedValue(undefined);

    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatementStream.mockResolvedValue({ stream, close });
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    await executeQueryStream({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
      req,
      res,
      format: 'csv',
    });

    expect(res.write).toHaveBeenNthCalledWith(1, 'date\n');
    expect(res.write).toHaveBeenNthCalledWith(2, '2023-11-21T00:00:00.000Z\n');
  });

  test('serializes DuckDB timestamp micros in non-fresh JSON results', async () => {
    const conn = {};

    dbMocks.getDBConnection.mockResolvedValue(conn);
    dbMocks.runPreparedStatement.mockResolvedValue([
      { date: { micros: 1700524800000000 }, count: 1n },
    ]);
    mongoMocks.retrieveFDA.mockResolvedValue({
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
      lastFetch: new Date('2026-04-08T00:00:00.000Z').toISOString(),
    });

    const rows = await executeQuery({
      service: 'svc',
      visibility: 'private',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaA', daId: 'daA' },
    });

    expect(rows).toEqual([{ date: '2023-11-21T00:00:00.000Z', count: 1 }]);
    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith(conn);
  });
});

describe('fetchFDA', () => {
  const agenda = {
    now: jest.fn(),
    create: jest.fn(),
  };

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    awsMocks.newUpload.mockReturnValue({
      done: jest.fn().mockResolvedValue(undefined),
    });
    mongoMocks.createFDAMongo.mockResolvedValue(undefined);
    mongoMocks.removeFDA.mockResolvedValue(undefined);
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.toParquet.mockResolvedValue(undefined);
    dbMocks.copyQueryToParquet.mockResolvedValue(undefined);
    pgMocks.uploadTable.mockResolvedValue(undefined);
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    agenda.create.mockImplementation((name, data) => {
      const job = {
        name,
        data,
        unique: jest.fn().mockReturnThis(),
        repeatEvery: jest.fn().mockReturnThis(),
        priority: jest.fn().mockReturnThis(),
        save: jest.fn().mockResolvedValue(undefined),
      };

      return job;
    });
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
  });

  test('creates one-row parquet synchronously and schedules immediate fetch', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
    });

    expect(mongoMocks.createFDAMongo).toHaveBeenCalledWith({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: { type: 'none' },
      timeColumn: 'timeinstant',
      cached: true,
      datasourceId: 'default',
      validationMode: 'strict',
      schema: null,
      lazy: false,
    });
    expect(pgMocks.uploadTable).toHaveBeenCalledWith(
      {},
      'svc',
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      'SELECT * FROM (SELECT id FROM users) AS fda_one_row LIMIT 0',
      'servicepath/fda1',
    );
    expect(dbMocks.toParquet).toHaveBeenCalledWith(
      {},
      'svc/servicepath/fda1.csv',
      'svc/servicepath/fda1.parquet',
      'timeinstant',
      undefined,
      undefined,
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.csv',
    );
    expect(agenda.now).toHaveBeenCalledWith('refresh-fda', {
      datasourceId: 'default',
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: 'timeinstant',
      refreshPolicy: {
        type: 'none',
      },
      objStgConf: undefined,
    });
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('uses a zero-row PostgreSQL query when source types are unavailable', async () => {
    const datasource = {
      datasourceId: 'default',
      type: 'postgres',
      config: {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
    };
    mongoMocks.retrieveDatasource
      .mockResolvedValueOnce(datasource)
      .mockResolvedValueOnce(datasource);
    pgMocks.validatePostgresQuery.mockResolvedValueOnce({
      columns: ['id'],
      fields: [],
    });

    await fetchFDA({
      fdaId: 'fda1',
      query: '  SELECT id FROM users;;;  ',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: { type: 'none' },
      defaultDataAccessEnabled: false,
    });

    expect(pgMocks.uploadTable).toHaveBeenCalledWith(
      {},
      'svc',
      expect.any(Object),
      'SELECT * FROM (SELECT id FROM users) AS fda_one_row LIMIT 0',
      'servicepath/fda1',
    );
    expect(dbMocks.toParquet).toHaveBeenCalledWith(
      {},
      'svc/servicepath/fda1.csv',
      'svc/servicepath/fda1.parquet',
      undefined,
      undefined,
      undefined,
    );
  });

  test('validationMode set to unchecked skips strict bootstrap path and default DA creation', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
      cached: true,
      datasourceId: 'default',
      validationMode: 'unchecked',
    });

    expect(pgMocks.uploadTable).not.toHaveBeenCalled();
    expect(dbMocks.toParquet).not.toHaveBeenCalled();
    expect(awsMocks.dropFile).not.toHaveBeenCalled();
    expect(mongoMocks.storeDA).not.toHaveBeenCalled();
    expect(mongoMocks.retrieveFDA).not.toHaveBeenCalled();
    expect(mongoMocks.retrieveDA).not.toHaveBeenCalled();

    expect(agenda.now).toHaveBeenCalledWith('refresh-fda', {
      datasourceId: 'default',
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: 'timeinstant',
      refreshPolicy: {
        type: 'none',
      },
      objStgConf: undefined,
    });
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('creates typed default DA filters when sourceSchema provides duckdb types', async () => {
    const validatePostgresQueryResult = {
      columns: ['age', 'timeinstant', 'name'],
      fields: [
        { name: 'age', duckdbType: 'INTEGER' },
        { name: 'timeinstant', duckdbType: 'TIMESTAMP' },
        { name: 'name', duckdbType: 'VARCHAR' },
      ],
    };

    pgMocks.validatePostgresQuery.mockResolvedValueOnce(
      validatePostgresQueryResult,
    );
    dbMocks.getDBConnection.mockReset().mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
    });
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT age, timeinstant, name FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
    });

    expect(dbMocks.copyQueryToParquet).toHaveBeenCalledWith(
      {},
      'SELECT CAST(NULL AS INTEGER) AS "age", CAST(NULL AS TIMESTAMP) AS "timeinstant", CAST(NULL AS VARCHAR) AS "name" WHERE FALSE',
      'svc/servicepath/fda1.parquet',
      'timeinstant',
      undefined,
      undefined,
    );
    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($age IS NULL OR "age" IN (SELECT CAST(value AS INTEGER) FROM unnest(string_split($age, ',')) AS split(value))) AND ($timeinstant IS NULL OR DATE_TRUNC('millisecond', CAST("timeinstant" AS TIMESTAMP)) = DATE_TRUNC('millisecond', CAST($timeinstant AS TIMESTAMP))) AND ($name IS NULL OR "name" IN (SELECT CAST(value AS VARCHAR) FROM unnest(string_split($name, ',')) AS split(value))) AND ($start IS NULL OR CAST("timeinstant" AS TIMESTAMP) >= CAST($start AS TIMESTAMP)) AND ($finish IS NULL OR CAST("timeinstant" AS TIMESTAMP) <= CAST($finish AS TIMESTAMP)) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'age', default: null },
        { name: 'timeinstant', default: null },
        { name: 'name', default: null },
        { name: 'start', default: null },
        { name: 'finish', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      { start: 'start', finish: 'finish' },
    );
  });

  test('creates default DA with optional filters, time range and pagination params', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: 'entity-id' },
        { column_name: 'limit' },
        { column_name: 'timeinstant' },
      ],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
    });

    expect(describeRun).toHaveBeenCalledWith(
      "DESCRIBE SELECT * FROM read_parquet('s3://svc/servicepath/fda1.parquet')",
    );
    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($entity_id IS NULL OR "entity-id" = $entity_id) AND ($limit IS NULL OR "limit" = $limit) AND ($timeinstant IS NULL OR DATE_TRUNC('millisecond', CAST("timeinstant" AS TIMESTAMP)) = DATE_TRUNC('millisecond', CAST($timeinstant AS TIMESTAMP))) AND ($start IS NULL OR CAST("timeinstant" AS TIMESTAMP) >= CAST($start AS TIMESTAMP)) AND ($finish IS NULL OR CAST("timeinstant" AS TIMESTAMP) <= CAST($finish AS TIMESTAMP)) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'entity_id', default: null },
        { name: 'limit', default: null },
        { name: 'timeinstant', default: null },
        { name: 'start', default: null },
        { name: 'finish', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      { start: 'start', finish: 'finish' },
    );
  });

  test('rejects mongodb FDA creation when collection is missing', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });

    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_1',
        query: { status: 'ok' },
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'mongo fda',
        refreshPolicy: { type: 'none' },
        defaultDataAccessEnabled: false,
        cached: false,
        datasourceId: 'mongo-ds',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });
  });

  test('rejects mongodb FDA creation when attrs are invalid', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });

    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_2',
        query: { status: 'ok' },
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'mongo fda',
        refreshPolicy: { type: 'none' },
        defaultDataAccessEnabled: false,
        cached: false,
        datasourceId: 'mongo-ds',
        validationMode: 'events',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });
  });

  test('rejects mongodb FDA creation when query is not an object', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });

    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_3',
        query: 'status = ok',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'mongo fda',
        refreshPolicy: { type: 'none' },
        defaultDataAccessEnabled: false,
        cached: false,
        datasourceId: 'mongo-ds',
        validationMode: 'events',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });
  });

  test('creates mongodb FDA as only-fresh when cached is false', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });

    await fetchFDA({
      fdaId: 'fda_mongo_4',
      query: { collection: 'events', filter: { status: 'ok' } },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo fda',
      refreshPolicy: { type: 'none' },
      defaultDataAccessEnabled: true,
      cached: false,
      datasourceId: 'mongo-ds',
      validationMode: 'unchecked',
    });

    expect(mongoMocks.createFDAMongo).toHaveBeenCalledWith({
      fdaId: 'fda_mongo_4',
      query: { collection: 'events', filter: { status: 'ok' } },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo fda',
      refreshPolicy: { type: 'none' },
      cached: false,
      datasourceId: 'mongo-ds',
      validationMode: 'unchecked',
      schema: null,
      lazy: false,
    });
    expect(mongoMocks.validateMongoQuery).not.toHaveBeenCalled();
  });

  test('validates only-fresh mongodb FDA against the live collection in strict mode', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });
    mongoMocks.validateMongoQuery.mockResolvedValueOnce(undefined);

    await fetchFDA({
      fdaId: 'fda_mongo_fresh_strict',
      query: { collection: 'events', filter: { status: 'ok' } },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo fresh fda',
      refreshPolicy: { type: 'none' },
      defaultDataAccessEnabled: true,
      cached: false,
      datasourceId: 'mongo-ds',
    });

    expect(mongoMocks.validateMongoQuery).toHaveBeenCalledWith(
      {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
      { collection: 'events', filter: { status: 'ok' } },
    );
    expect(mongoMocks.createFDAMongo).toHaveBeenCalled();
  });

  test('rejects only-fresh mongodb FDA creation when live query validation fails', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });
    mongoMocks.validateMongoQuery.mockRejectedValueOnce(
      new FDAError(500, 'MongoDBServerError', 'collection not found'),
    );

    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_fresh_invalid',
        query: { collection: 'missing', filter: {} },
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'mongo fresh fda',
        refreshPolicy: { type: 'none' },
        defaultDataAccessEnabled: true,
        cached: false,
        datasourceId: 'mongo-ds',
      }),
    ).rejects.toMatchObject({ status: 500, type: 'MongoDBServerError' });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
  });

  test('creates a cached Mongo FDA in strict mode from the columns declared by the query', async () => {
    const mongoDatasource = {
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    };
    const mongoQuery = {
      collection: 'events',
      filter: {},
      projection: { label: 1, observedAt: 1 },
    };
    mongoMocks.retrieveDatasource
      .mockResolvedValueOnce(mongoDatasource)
      .mockResolvedValueOnce(mongoDatasource);
    mongoMocks.validateMongoQuery.mockResolvedValueOnce(undefined);

    await fetchFDA({
      fdaId: 'fda_mongo_strict',
      query: mongoQuery,
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo strict fda',
      refreshPolicy: { type: 'none' },
      timeColumn: 'observedAt',
      defaultDataAccessEnabled: true,
      cached: true,
      datasourceId: 'mongo-ds',
    });

    expect(mongoMocks.validateMongoQuery).toHaveBeenCalledWith(
      { uri: 'mongodb://mongo:27017', database: 'svc' },
      mongoQuery,
    );
    expect(mongoMocks.createMongoCursorReader).not.toHaveBeenCalled();

    expect(mongoMocks.createFDAMongo).toHaveBeenCalledWith({
      fdaId: 'fda_mongo_strict',
      query: mongoQuery,
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo strict fda',
      refreshPolicy: { type: 'none' },
      timeColumn: 'observedAt',
      cached: true,
      datasourceId: 'mongo-ds',
      validationMode: 'strict',
      schema: [
        { name: 'label', type: null },
        { name: 'observedAt', type: null },
      ],
      lazy: false,
    });

    // The bootstrap snapshot is written as a pure, zero-row DuckDB query
    expect(dbMocks.copyQueryToParquet).toHaveBeenCalledWith(
      {},
      'SELECT CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS VARCHAR) AS "observedAt" WHERE FALSE',
      'svc/servicepath/fda_mongo_strict.parquet',
      'observedAt',
      undefined,
      undefined,
    );
    expect(awsMocks.newUpload).not.toHaveBeenCalled();
    expect(dbMocks.toParquet).not.toHaveBeenCalled();
  });

  test('creates a cached Mongo FDA in strict mode from the final aggregation stage columns', async () => {
    const mongoDatasource = {
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    };
    mongoMocks.retrieveDatasource
      .mockResolvedValueOnce(mongoDatasource)
      .mockResolvedValueOnce(mongoDatasource);
    mongoMocks.validateMongoQuery.mockResolvedValueOnce(undefined);

    await fetchFDA({
      fdaId: 'fda_mongo_agg',
      query: {
        collection: 'events',
        aggregation: [
          { $match: { site: 'lab' } },
          { $group: { _id: '$status', total: { $sum: 1 } } },
        ],
      },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'mongo strict aggregation fda',
      refreshPolicy: { type: 'none' },
      defaultDataAccessEnabled: false,
      cached: true,
      datasourceId: 'mongo-ds',
    });

    expect(dbMocks.copyQueryToParquet).toHaveBeenCalledWith(
      {},
      'SELECT CAST(NULL AS VARCHAR) AS "_id", CAST(NULL AS VARCHAR) AS "total" WHERE FALSE',
      'svc/servicepath/fda_mongo_agg.parquet',
      undefined,
      undefined,
      undefined,
    );
  });

  test('rejects a cached strict Mongo FDA whose query does not declare its output columns', async () => {
    const mongoDatasource = {
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    };
    mongoMocks.retrieveDatasource.mockResolvedValueOnce(mongoDatasource);

    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_undeclared',
        query: { collection: 'events', filter: {} },
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'mongo undeclared columns fda',
        refreshPolicy: { type: 'none' },
        defaultDataAccessEnabled: false,
        cached: true,
        datasourceId: 'mongo-ds',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
  });

  test('creates default DA without time filters when FDA has no timeColumn', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [{ column_name: 'name' }],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      defaultDataAccessEnabled: true,
    });

    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($name IS NULL OR "name" = $name) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'name', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      undefined,
    );
  });

  test('creates default DA with time filters when timeColumn matches columns case-insensitively', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: 'TimeInstant' },
        { column_name: 'name' },
      ],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
    });

    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($timeinstant IS NULL OR DATE_TRUNC('millisecond', CAST("TimeInstant" AS TIMESTAMP)) = DATE_TRUNC('millisecond', CAST($timeinstant AS TIMESTAMP))) AND ($name IS NULL OR "name" = $name) AND ($start IS NULL OR CAST("TimeInstant" AS TIMESTAMP) >= CAST($start AS TIMESTAMP)) AND ($finish IS NULL OR CAST("TimeInstant" AS TIMESTAMP) <= CAST($finish AS TIMESTAMP)) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'timeinstant', default: null },
        { name: 'name', default: null },
        { name: 'start', default: null },
        { name: 'finish', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      { start: 'start', finish: 'finish' },
    );
  });

  test('creates default DA without time range when configured timeColumn is not present in parquet columns', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: 'timeinstant' },
        { column_name: 'name' },
      ],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'observed_at',
      defaultDataAccessEnabled: true,
    });

    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($timeinstant IS NULL OR "timeinstant" = $timeinstant) AND ($name IS NULL OR "name" = $name) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'timeinstant', default: null },
        { name: 'name', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      undefined,
    );
  });

  test('creates default DA with pagination only when parquet has no columns', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
    });

    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      'SELECT *, COUNT(*) OVER() as __total LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)',
      [
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      undefined,
    );
  });

  test('sanitizes generated default DA param names and avoids reserved collisions', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: '123value' },
        { column_name: '!!!' },
        { column_name: 'offset' },
        { column_name: 'my"col' },
      ],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      defaultDataAccessEnabled: true,
    });

    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      'Default Data Access providing access to whole FDA data. It has parameters for all columns in the FDA.',
      `SELECT *, COUNT(*) OVER() as __total WHERE ($col_123value IS NULL OR "123value" = $col_123value) AND ($col IS NULL OR "!!!" = $col) AND ($offset IS NULL OR "offset" = $offset) AND ($my_col IS NULL OR "my""col" = $my_col) LIMIT CAST($pageSize AS BIGINT) OFFSET CAST($pageStart AS BIGINT)`,
      [
        { name: 'col_123value', default: null },
        { name: 'col', default: null },
        { name: 'offset', default: null },
        { name: 'my_col', default: null },
        { name: 'pageSize', default: '9223372036854775807' },
        { name: 'pageStart', default: 0 },
      ],
      undefined,
    );
  });

  test('does not create default DA when disabled', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: false,
    });

    expect(mongoMocks.storeDA).not.toHaveBeenCalled();
  });

  test('does not create parquet snippet or default DA when FDA is only-fresh', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT id FROM users;',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'test FDA',
      refreshPolicy: {
        type: 'none',
      },
      timeColumn: 'timeinstant',
      defaultDataAccessEnabled: true,
      cached: false,
    });

    expect(pgMocks.uploadTable).not.toHaveBeenCalled();
    expect(dbMocks.toParquet).not.toHaveBeenCalled();
    expect(mongoMocks.storeDA).toHaveBeenCalledTimes(1);
    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      'defaultDataAccess',
      expect.any(String),
      'SELECT *',
      [],
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('creates custom DAs on only-fresh PostgreSQL FDAs without DuckDB validation', async () => {
    mongoMocks.retrieveFDA.mockResolvedValueOnce({
      query: 'SELECT id FROM users',
      visibility: 'public',
      servicePath: '/servicepath',
      cached: false,
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      type: 'postgres',
      config: {},
    });

    await createDA(
      'svc',
      'fda1',
      'da1',
      'desc',
      'SELECT id WHERE id = $id',
      [{ name: 'id' }],
      'public',
      '/servicepath',
    );

    expect(dbMocks.validateDAQuery).not.toHaveBeenCalled();
    expect(mongoMocks.storeDA).toHaveBeenCalledTimes(1);
  });

  test('rejects only-fresh DA queries that are not a FROM-less SELECT', async () => {
    mongoMocks.retrieveFDA.mockResolvedValueOnce({
      query: 'SELECT id FROM users',
      visibility: 'public',
      servicePath: '/servicepath',
      cached: false,
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      type: 'postgres',
      config: {},
    });

    await expect(
      createDA(
        'svc',
        'fda1',
        'da1',
        'desc',
        'SELECT id FROM users',
        [],
        'public',
        '/servicepath',
      ),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidDAQuery' });
    expect(mongoMocks.storeDA).not.toHaveBeenCalled();
  });

  test('rejects custom DA creation on only-fresh MongoDB FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValueOnce({
      query: { collection: 'events' },
      visibility: 'public',
      servicePath: '/servicepath',
      cached: false,
      datasourceId: 'mongo-ds',
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      type: 'mongodb',
      config: {},
    });

    await expect(
      createDA(
        'svc',
        'fda1',
        'da1',
        'desc',
        'SELECT device',
        [],
        'public',
        '/servicepath',
      ),
    ).rejects.toMatchObject({ status: 409, type: 'FDAOnlyFresh' });
    expect(mongoMocks.storeDA).not.toHaveBeenCalled();
  });

  test.each([
    [
      'created',
      () =>
        createDA(
          'svc',
          'fda1',
          'defaultDataAccess',
          'desc',
          'SELECT id',
          [],
          'public',
          '/servicepath',
        ),
    ],
    [
      'updated',
      () =>
        putDA(
          'svc',
          'fda1',
          'defaultDataAccess',
          'desc',
          'SELECT id',
          [],
          'public',
          '/servicepath',
        ),
    ],
    [
      'deleted',
      () =>
        deleteDA('svc', 'fda1', 'defaultDataAccess', 'public', '/servicepath'),
    ],
  ])(
    'fixed defaultDataAccess of only-fresh FDAs cannot be %s',
    async (name, operation) => {
      mongoMocks.retrieveFDA.mockResolvedValueOnce({
        query: 'SELECT id FROM users',
        visibility: 'public',
        servicePath: '/servicepath',
        cached: false,
      });

      await expect(operation()).rejects.toMatchObject({
        status: 409,
        type: 'FDAOnlyFresh',
      });
      expect(mongoMocks.storeDA).not.toHaveBeenCalled();
      expect(mongoMocks.updateDA).not.toHaveBeenCalled();
      expect(mongoMocks.removeDA).not.toHaveBeenCalled();
    },
  );

  test('rolls back FDA provisioning when default DA creation fails', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [{ column_name: 'name' }],
    });

    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun })
      .mockResolvedValueOnce({});
    dbMocks.releaseDBConnection.mockReset().mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    dbMocks.validateDAQuery.mockRejectedValueOnce(
      new Error('invalid default DA'),
    );
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT id FROM users;',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'test FDA',
        refreshPolicy: {
          type: 'none',
        },
        timeColumn: 'timeinstant',
        defaultDataAccessEnabled: true,
      }),
    ).rejects.toMatchObject({
      status: 500,
      type: 'DefaultDataAccessCreationError',
    });

    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.csv',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.parquet',
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('schedules periodic refresh for interval policy', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '10 minutes' },
      },
      timeColumn: 'timeinstant',
    });

    expect(agenda.create).toHaveBeenCalledWith('refresh-fda-recurring', {
      datasourceId: 'default',
      fdaId: 'fda1',
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: 'timeinstant',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '10 minutes' },
      },
      objStgConf: undefined,
    });

    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;

    expect(refreshJob.unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('10 minutes', {
      skipImmediate: true,
    });
    expect(refreshJob.save).toHaveBeenCalled();
    expect(refreshJob.save).toHaveBeenCalled();
  });

  test('fails when refresh interval is larger than partition size', async () => {
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(false);

    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicePath',
        description: 'desc',
        refreshPolicy: {
          type: 'interval',
          params: { refreshInterval: '2 days' },
        },
        timeColumn: 'timeinstant',
        objStgConf: { partition: 'day' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message:
        'Refresh interval "2 days" must be smaller or equal than partition size "day".',
    });

    expect(agenda.create).not.toHaveBeenCalled();
  });
  test('rolls back FDA provisioning and rethrows when parquet creation fails', async () => {
    const uploadError = new Error('S3 unreachable');
    pgMocks.uploadTable.mockRejectedValue(uploadError);

    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toBe(uploadError);

    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.csv',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.parquet',
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('fetchFDA with interval policy and windowSize schedules clean-partition job', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'interval',
        params: {
          refreshInterval: '1 hour',
          fetchSize: 'week',
          windowSize: 'week',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: { partition: 'week' },
      defaultDataAccessEnabled: false,
      cached: true,
    });

    const cleanCreateCalls = agenda.create.mock.calls.filter(
      ([name]) => name === 'clean-partition-recurring',
    );
    expect(cleanCreateCalls).toHaveLength(1);
    expect(cleanCreateCalls[0][1]).toEqual({
      fdaId: 'fda1',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'week',
      objStgConf: { partition: 'week' },
    });

    const cleanJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'clean-partition-recurring',
    ).value;
    expect(cleanJob.unique).toHaveBeenCalledWith({
      name: 'clean-partition-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(cleanJob.repeatEvery).toHaveBeenCalledWith('1 hour', {
      skipImmediate: true,
    });
    expect(cleanJob.save).toHaveBeenCalled();

    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('1 hour', {
      skipImmediate: true,
    });
  });

  test('fetchFDA with window refresh policy schedules cleanup', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: {
        partition: 'day',
      },
    });

    expect(agenda.create).toHaveBeenCalledWith(
      'refresh-fda-recurring',
      expect.any(Object),
    );
    expect(agenda.create).toHaveBeenCalledWith('clean-partition-recurring', {
      fdaId: 'fda1',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'day',
      objStgConf: {
        partition: 'day',
      },
    });

    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });

    const cleanJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'clean-partition-recurring',
    ).value;
    expect(cleanJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });
  });

  test('fetchFDA with window refresh policy schedules consistency refresh', async () => {
    const fixedDate = new Date('2026-07-21T00:00:00.000Z');
    jest.useFakeTimers({ now: fixedDate });

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          consistencyRefreshInterval: '1 week',
          fetchSize: 'day',
          windowSize: 'month',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: {
        partition: 'day',
      },
    });

    expect(agenda.create).toHaveBeenNthCalledWith(
      2, // second call (first: refresh-fda-recurring, second: consistency)
      'consistency-refresh-fda-recurring',
      expect.objectContaining({
        fdaId: 'fda1',
        service: 'svc',
        servicePath: '/servicepath',
        timeColumn: 'timeinstant',
        refreshPolicy: expect.objectContaining({
          type: 'window',
          params: expect.objectContaining({
            refreshInterval: '0 0 * * *',
            consistencyRefreshInterval: '1 week',
            fetchSize: 'day',
            windowSize: 'month',
          }),
        }),
        objStgConf: expect.objectContaining({
          partition: 'day',
        }),
        datasourceId: 'default',
      }),
    );

    const consistencyJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'consistency-refresh-fda-recurring',
    ).value;
    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;

    expect(consistencyJob.data).not.toHaveProperty('query');
    expect(refreshJob.data).not.toHaveProperty('query');
    expect(consistencyJob.unique).toHaveBeenCalledWith({
      name: 'consistency-refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(consistencyJob.priority).toHaveBeenCalledWith('high');
    expect(consistencyJob.repeatEvery).toHaveBeenCalledWith('1 week', {
      skipImmediate: true,
    });
    expect(consistencyJob.save).toHaveBeenCalled();

    jest.useRealTimers();
  });

  test('fetchFDA rejects consistency refresh interval for non-window policies', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'interval',
          params: {
            refreshInterval: '0 0 * * *',
            consistencyRefreshInterval: '1 month',
          },
        },
        timeColumn: 'timeinstant',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message:
        'consistencyRefreshInterval is only supported for window refresh policy.',
    });

    expect(agenda.create).not.toHaveBeenCalledWith(
      'consistency-refresh-fda-recurring',
      expect.any(Object),
    );
  });

  test('fetchFDA rejects when consistencyRefreshInterval is not greater than refreshInterval', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: {
            refreshInterval: '1 day',
            consistencyRefreshInterval: '12 hours',
            fetchSize: 'day',
            windowSize: 'day',
          },
        },
        timeColumn: 'timeinstant',
        objStgConf: {
          partition: 'day',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: expect.stringContaining('must be greater than refreshInterval'),
    });
  });

  test('fetchFDA accepts when consistencyRefreshInterval is greater than refreshInterval', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '1 day',
          consistencyRefreshInterval: '1 week',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: {
        partition: 'day',
      },
    });

    expect(agenda.create).toHaveBeenCalledWith(
      'consistency-refresh-fda-recurring',
      expect.objectContaining({
        fdaId: 'fda1',
        service: 'svc',
        servicePath: '/servicepath',
      }),
    );
  });

  test('fetchFDA with window refresh policy does not schedule consistency refresh when not provided', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: {
        partition: 'day',
      },
    });

    expect(agenda.create).not.toHaveBeenCalledWith(
      'consistency-refresh-fda-recurring',
      expect.any(Object),
    );
  });

  test('fetchFDA throws when servicePath is missing', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidServicePath',
    });
  });

  test('fetchFDA throws when servicePath is missing', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidServicePath',
    });
  });

  test('fetchFDA throws InvalidServicePath for invalid servicePath format', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidServicePath',
      message:
        'Fiware-ServicePath must be a non-root absolute path (e.g. /servicepath)',
    });
  });
});

describe('uploadFDA', () => {
  const agenda = {
    now: jest.fn(),
  };
  const uploadDone = jest.fn();
  let uploadDir;
  let uploadFile;

  beforeAll(() => {
    uploadDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fda-upload-api-'));
    uploadFile = path.join(uploadDir, 'upload.csv');
    fs.writeFileSync(uploadFile, 'id,value\n1,10\n');
  });

  afterAll(() => {
    fs.rmSync(uploadDir, { recursive: true, force: true });
  });

  beforeEach(() => {
    jest.clearAllMocks();
    mongoMocks.createFDAMongo.mockResolvedValue(undefined);
    mongoMocks.removeFDA.mockResolvedValue(undefined);
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    uploadDone.mockReset().mockResolvedValue(undefined);
    awsMocks.newUpload.mockReset().mockReturnValue({ done: uploadDone });
  });

  function uploadRequest(overrides = {}) {
    return {
      fdaId: 'fda-upload',
      tempFilePath: uploadFile,
      originalname: 'upload.csv',
      mimetype: 'text/csv',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      ...overrides,
    };
  }

  test('normalizes upload validity before persisting and scheduling', async () => {
    const before = Date.now();
    await uploadFDA({
      fdaId: 'limited-upload',
      tempFilePath: uploadFile,
      service: 'svc',
      visibility: 'public',
      servicePath: '/public',
      maxDownloads: 5,
      validityPeriod: '7 days',
    });
    const policy = mongoMocks.createFDAMongo.mock.calls[0][0].downloadPolicy;
    expect(policy.maxDownloads).toBe(5);
    expect(policy.expirationDate).toBeInstanceOf(Date);
    expect(policy.expirationDate.getTime()).toBeGreaterThanOrEqual(
      before + 7 * 86400000,
    );
    expect(policy.expirationDate.getTime()).toBeLessThanOrEqual(
      Date.now() + 7 * 86400000,
    );
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('rejects an invalid upload policy before inserting or scheduling', async () => {
    await expect(
      uploadFDA({ fdaId: 'limited-upload', maxDownloads: 0 }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidDownloadPolicy' });
    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('creates upload FDA in mongo and enqueues upload-fda agenda job', async () => {
    const response = await uploadFDA({
      fdaId: 'fda-upload',
      tempFilePath: uploadFile,
      originalname: 'upload.csv',
      mimetype: 'text/csv',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'upload test',
      timeColumn: 'event_date',
      objStgConf: { partition: 'day' },
      defaultDataAccessEnabled: false,
    });

    expect(response).toEqual({ id: 'fda-upload', status: 'pending' });
    expect(mongoMocks.createFDAMongo).toHaveBeenCalledWith({
      fdaId: 'fda-upload',
      query: null,
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'upload test',
      refreshPolicy: { type: 'none' },
      timeColumn: 'event_date',
      objStgConf: { partition: 'day' },
      cached: true,
      datasourceId: null,
      validationMode: 'strict',
      schema: null,
    });
    expect(agenda.now).toHaveBeenCalledWith(
      'upload-fda',
      expect.objectContaining({
        fdaId: 'fda-upload',
        service: 'svc',
        servicePath: '/servicepath',
        visibility: 'public',
        timeColumn: 'event_date',
        objStgConf: { partition: 'day' },
        defaultDataAccessEnabled: false,
      }),
    );

    const [, jobData] = agenda.now.mock.calls[0];
    expect(jobData).not.toHaveProperty('datasourceId');
  });

  test('stores the uploaded file in object storage and enqueues its key instead of the local path', async () => {
    await uploadFDA(uploadRequest());

    const [client, bucket, uploadKey, body, partSize, queueSize] =
      awsMocks.newUpload.mock.calls[0];
    expect(client).toEqual({});
    expect(bucket).toBe('svc');
    expect(uploadKey).toMatch(
      /^tmp\/servicepath\/fda-upload\.upload\/[0-9a-f-]{36}\.csv$/,
    );
    expect(body).toBeInstanceOf(fs.ReadStream);
    expect(body.destroyed).toBe(true);
    expect(partSize).toBe(10);
    expect(queueSize).toBe(1);
    expect(uploadDone).toHaveBeenCalledTimes(1);

    const [, jobData] = agenda.now.mock.calls[0];
    expect(jobData.uploadKey).toBe(uploadKey);
    expect(jobData).not.toHaveProperty('tempFilePath');
    expect(mongoMocks.createFDAMongo.mock.invocationCallOrder[0]).toBeLessThan(
      awsMocks.newUpload.mock.invocationCallOrder[0],
    );
  });

  test('reports a bucket quota failure while storing the file as StorageQuotaExceeded and removes the FDA', async () => {
    uploadDone.mockRejectedValueOnce(
      Object.assign(new Error('Bucket quota exceeded'), {
        Code: 'XMinioAdminBucketQuotaExceeded',
      }),
    );

    await expect(uploadFDA(uploadRequest())).rejects.toMatchObject({
      status: 507,
      type: 'StorageQuotaExceeded',
    });

    const [, , uploadKey] = awsMocks.newUpload.mock.calls[0];
    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda-upload',
      '/servicepath',
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('reports any other failure while storing the file as UploadError and removes the FDA', async () => {
    uploadDone.mockRejectedValueOnce(new Error('connection reset'));

    await expect(uploadFDA(uploadRequest())).rejects.toMatchObject({
      status: 503,
      type: 'UploadError',
      message: 'Error uploading file to object storage: connection reset',
    });

    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda-upload',
      '/servicepath',
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('removes the stored file and the FDA when the upload job cannot be enqueued', async () => {
    agenda.now.mockRejectedValueOnce(new Error('agenda down'));

    await expect(uploadFDA(uploadRequest())).rejects.toThrow('agenda down');

    const [, , uploadKey] = awsMocks.newUpload.mock.calls[0];
    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda-upload',
      '/servicepath',
    );
  });

  test('reports a local file that cannot be read as UploadError and removes the FDA', async () => {
    await expect(
      uploadFDA(
        uploadRequest({ tempFilePath: path.join(uploadDir, 'missing.csv') }),
      ),
    ).rejects.toMatchObject({ status: 503, type: 'UploadError' });

    expect(awsMocks.newUpload).not.toHaveBeenCalled();
    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda-upload',
      '/servicepath',
    );
  });

  function spyLogger() {
    return {
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      debug: jest.fn(),
    };
  }

  test('removes the FDA even when the stored file of a failed upload cannot be removed', async () => {
    const requestLogger = spyLogger();
    uploadDone.mockRejectedValueOnce(new Error('connection reset'));
    awsMocks.dropFile.mockImplementation(async (_client, _bucket, key) => {
      if (key.includes('.upload/')) {
        throw new Error('minio down');
      }
    });

    await expect(
      runWithLogger(requestLogger, () => uploadFDA(uploadRequest())),
    ).rejects.toMatchObject({ type: 'UploadError' });

    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fda-upload',
      '/servicepath',
    );
    expect(requestLogger.warn).toHaveBeenCalledWith(
      expect.objectContaining({
        err: expect.objectContaining({ message: 'minio down' }),
        fdaId: 'fda-upload',
      }),
      'Could not remove the uploaded file of a failed upload',
    );
  });

  test('removes the stored file and keeps the original error when the FDA of a failed upload cannot be removed', async () => {
    const requestLogger = spyLogger();
    uploadDone.mockRejectedValueOnce(new Error('connection reset'));
    mongoMocks.removeFDA.mockRejectedValueOnce(new Error('mongo down'));

    await expect(
      runWithLogger(requestLogger, () => uploadFDA(uploadRequest())),
    ).rejects.toMatchObject({ type: 'UploadError' });

    const [, , uploadKey] = awsMocks.newUpload.mock.calls[0];
    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
    expect(requestLogger.warn).toHaveBeenCalledWith(
      expect.objectContaining({
        err: expect.objectContaining({ message: 'mongo down' }),
        fdaId: 'fda-upload',
      }),
      'Could not remove the FDA of a failed upload',
    );
  });

  test.each([
    ['succeeds', () => uploadDone.mockResolvedValueOnce(undefined)],
    [
      'fails before reading the file',
      () => uploadDone.mockRejectedValueOnce(new Error('connection reset')),
    ],
  ])(
    'closes the descriptor of the local file when the copy %s',
    async (_case, arrange) => {
      arrange();
      const openSpy = jest.spyOn(fs.promises, 'open');

      try {
        await uploadFDA(uploadRequest()).catch(() => {});

        const file = await openSpy.mock.results[0].value;
        const [, , , body] = awsMocks.newUpload.mock.calls[0];
        if (!body.closed) {
          await new Promise((resolve) => body.once('close', resolve));
        }
        expect(file.fd).toBe(-1);
      } finally {
        openSpy.mockRestore();
      }
    },
  );

  test('rejects invalid objStgConf.partition before enqueueing the upload job', async () => {
    await expect(
      uploadFDA({
        fdaId: 'fda-upload',
        tempFilePath: '/tmp/upload.csv',
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        timeColumn: 'reading',
        objStgConf: { partition: 'invalid' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'Invalid partition type "invalid".',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(jobsMocks.getAgenda).not.toHaveBeenCalled();
  });

  test('rejects invalid timeColumn names before enqueueing the upload job', async () => {
    await expect(
      uploadFDA({
        fdaId: 'fda-upload',
        tempFilePath: '/tmp/upload.csv',
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        timeColumn: 'reading-total',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'Invalid time column name "reading-total".',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(jobsMocks.getAgenda).not.toHaveBeenCalled();
  });

  test('rejects invalid compression values before enqueueing the upload job', async () => {
    await expect(
      uploadFDA({
        fdaId: 'fda-upload',
        tempFilePath: '/tmp/upload.csv',
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        objStgConf: { compression: 'gzip' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'Invalid compression type "gzip".',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(jobsMocks.getAgenda).not.toHaveBeenCalled();
  });

  test('rejects partitioning when timeColumn is missing', async () => {
    await expect(
      uploadFDA({
        fdaId: 'fda-upload',
        tempFilePath: '/tmp/upload.csv',
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        objStgConf: { partition: 'day' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'timeColumn is required when using objStgConf.partition.',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(jobsMocks.getAgenda).not.toHaveBeenCalled();
  });

  test('rejects non-object objStgConf values', async () => {
    await expect(
      uploadFDA({
        fdaId: 'fda-upload',
        tempFilePath: '/tmp/upload.csv',
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        objStgConf: [],
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'objStgConf must be a JSON object.',
    });

    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    expect(jobsMocks.getAgenda).not.toHaveBeenCalled();
  });
});

describe('processUploadFDAJob', () => {
  const uploadKey = 'tmp/servicepath/upload_csv_ok.upload/file-id.csv';

  function writeTempUploadFile(content, ext = '.csv') {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fda-upload-test-'));
    const filePath = path.join(dir, `upload${ext}`);
    fs.writeFileSync(filePath, content);
    return { dir, filePath };
  }

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.listObjectsWithSize
      .mockReset()
      .mockResolvedValue([
        { key: 'servicepath/upload_csv_ok.parquet', size: 123 },
      ]);
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.newUpload.mockReturnValue({
      done: jest.fn().mockResolvedValue(undefined),
    });
    awsMocks.dropFile.mockReset().mockResolvedValue(undefined);
    awsMocks.getObjectBuffer
      .mockReset()
      .mockResolvedValue(Buffer.from('id,value\n1,10\n2,20\n'));
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.toParquet.mockReset().mockResolvedValue(undefined);
    mongoMocks.updateFDAStatus.mockResolvedValue(undefined);
    mongoMocks.updateFDALastFetch.mockResolvedValue(undefined);
  });

  function uploadJob(overrides = {}) {
    return {
      fdaId: 'upload_csv_ok',
      service: 'svc',
      servicePath: '/servicepath',
      visibility: 'public',
      uploadKey,
      originalname: 'upload.csv',
      mimetype: 'text/csv',
      objStgConf: {},
      cached: true,
      defaultDataAccessEnabled: false,
      ...overrides,
    };
  }

  test('reads the uploaded file from object storage, marks the FDA completed and removes the file', async () => {
    await processUploadFDAJob(uploadJob());

    expect(awsMocks.getObjectBuffer).toHaveBeenCalledWith({}, 'svc', uploadKey);
    expect(dbMocks.toParquet).toHaveBeenCalledWith(
      {},
      expect.stringContaining('svc/tmp/upload_csv_ok_'),
      'svc/servicepath/upload_csv_ok.parquet',
      undefined,
      undefined,
      undefined,
    );
    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'completed',
        lastRefresh: {
          durationMs: expect.any(Number),
          bytesFetched: Buffer.byteLength('id,value\n1,10\n2,20\n'),
        },
      }),
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
  });

  test('removes the uploaded file from object storage when processing fails', async () => {
    dbMocks.toParquet.mockRejectedValueOnce(new Error('duckdb explode'));

    await expect(processUploadFDAJob(uploadJob())).rejects.toMatchObject({
      type: 'UploadError',
    });

    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
  });

  test('marks the FDA failed when the uploaded file is not in object storage', async () => {
    awsMocks.getObjectBuffer.mockRejectedValueOnce(
      Object.assign(new Error(`File ${uploadKey} not found in bucket svc`), {
        status: 500,
        type: 'S3ObjectNotFound',
      }),
    );

    await expect(processUploadFDAJob(uploadJob())).rejects.toMatchObject({
      type: 'S3ObjectNotFound',
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        fdaId: 'upload_csv_ok',
        status: 'failed',
        error: `File ${uploadKey} not found in bucket svc`,
      }),
    );
    expect(dbMocks.toParquet).not.toHaveBeenCalled();
  });

  test('still completes when the uploaded file cannot be removed afterwards', async () => {
    awsMocks.dropFile.mockImplementation(async (_client, _bucket, key) => {
      if (key === uploadKey) {
        throw new Error('minio down');
      }
    });

    await expect(processUploadFDAJob(uploadJob())).resolves.toBeUndefined();

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({ status: 'completed' }),
    );
  });

  test('processes a local file from upload jobs enqueued before files were stored in object storage', async () => {
    const { dir, filePath } = writeTempUploadFile('id,value\n1,10\n2,20\n');

    try {
      await processUploadFDAJob({
        fdaId: 'upload_csv_ok',
        service: 'svc',
        servicePath: '/servicepath',
        visibility: 'public',
        tempFilePath: filePath,
        originalname: 'upload.csv',
        mimetype: 'text/csv',
        description: 'upload test',
        objStgConf: {},
        cached: true,
        defaultDataAccessEnabled: false,
      });

      expect(dbMocks.toParquet).toHaveBeenCalledWith(
        {},
        expect.stringContaining('svc/tmp/upload_csv_ok_'),
        'svc/servicepath/upload_csv_ok.parquet',
        undefined,
        undefined,
        undefined,
      );
      expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
        expect.objectContaining({
          service: 'svc',
          fdaId: 'upload_csv_ok',
          servicePath: '/servicepath',
          status: 'completed',
          progress: 100,
          lastRefresh: {
            durationMs: expect.any(Number),
            bytesFetched: Buffer.byteLength('id,value\n1,10\n2,20\n'),
          },
        }),
      );
      expect(fs.existsSync(filePath)).toBe(false);
      expect(awsMocks.getObjectBuffer).not.toHaveBeenCalled();
      expect(mongoMocks.updateFDAStorage).toHaveBeenCalledWith(
        'svc',
        'upload_csv_ok',
        '/servicepath',
        {
          bytes: 123,
          objects: 1,
          partitions: 0,
          measuredAt: expect.any(Date),
        },
      );
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  test('fails with InvalidTimeColumn when declared timeColumn is not in uploaded file', async () => {
    await expect(
      processUploadFDAJob(
        uploadJob({ fdaId: 'upload_bad_timecol', timeColumn: 'event_date' }),
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidTimeColumn',
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        service: 'svc',
        fdaId: 'upload_bad_timecol',
        servicePath: '/servicepath',
        status: 'failed',
        progress: 0,
        error: 'Column "event_date" not found in the uploaded file',
      }),
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith({}, 'svc', uploadKey);
  });

  test('wraps non-FDAError parquet failures as UploadError and marks FDA failed', async () => {
    dbMocks.toParquet.mockRejectedValueOnce(new Error('duckdb explode'));

    await expect(
      processUploadFDAJob(uploadJob({ fdaId: 'upload_parquet_fail' })),
    ).rejects.toMatchObject({
      status: 500,
      type: 'UploadError',
      message: 'duckdb explode',
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        service: 'svc',
        fdaId: 'upload_parquet_fail',
        servicePath: '/servicepath',
        status: 'failed',
        progress: 0,
        error: 'duckdb explode',
      }),
    );
  });
});

describe('putFDA', () => {
  const agenda = {
    now: jest.fn(),
  };

  beforeEach(() => {
    jest.clearAllMocks();
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      query: 'SELECT id FROM users',
    });
    mongoMocks.regenerateFDA.mockResolvedValue({
      query: 'SELECT id FROM users',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
  });

  test('regenerates FDA and schedules refresh job immediately', async () => {
    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
    );
    expect(agenda.now).toHaveBeenCalledWith('refresh-fda', {
      datasourceId: 'default',
      fdaId: 'fda42',
      query: 'SELECT id FROM users',
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: undefined,
      refreshPolicy: undefined,
      objStgConf: undefined,
    });
  });

  test('regenerates sliding-window FDA and schedules refresh and clean job immediately', async () => {
    mongoMocks.regenerateFDA.mockResolvedValue({
      query: 'SELECT id FROM users',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
    });
    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
    );
    expect(agenda.now).toHaveBeenCalledWith('refresh-fda', {
      datasourceId: 'default',
      fdaId: 'fda42',
      query: expect.stringMatching(
        /^SELECT \* FROM \(SELECT id FROM users\) q WHERE undefined >= TIMESTAMP '.*' AND undefined < NOW\(\)$/,
      ),
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: undefined,
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      objStgConf: undefined,
    });
    expect(agenda.now).toHaveBeenNthCalledWith(2, 'clean-partition', {
      fdaId: 'fda42',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'day',
      objStgConf: undefined,
    });

    expect(agenda.now).toHaveBeenCalledWith('clean-partition', {
      fdaId: 'fda42',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'day',
      objStgConf: undefined,
    });
  });

  test('regenerates a Mongo sliding-window FDA using the Mongo window query builder', async () => {
    const fixedDate = new Date('2026-07-21T00:00:00.000Z');
    jest.useFakeTimers({ now: fixedDate });

    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      datasourceId: 'mongo-ds',
      query: { collection: 'events', filter: { status: 'ok' } },
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });
    mongoMocks.regenerateFDA.mockResolvedValue({
      query: { collection: 'events', filter: { status: 'ok' } },
      timeColumn: 'observedAt',
      datasourceId: 'mongo-ds',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
    });

    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(mongoMocks.retrieveDatasource).toHaveBeenCalledWith(
      'svc',
      'mongo-ds',
    );
    expect(agenda.now).toHaveBeenCalledWith('refresh-fda', {
      datasourceId: 'mongo-ds',
      fdaId: 'fda42',
      query: {
        collection: 'events',
        filter: {
          $and: [
            { status: 'ok' },
            {
              $expr: {
                $and: [
                  {
                    $gte: ['$observedAt', new Date('2026-07-20T00:00:00.000Z')],
                  },
                  { $lt: ['$observedAt', '$$NOW'] },
                ],
              },
            },
          ],
        },
      },
      service: 'svc',
      servicePath: '/servicepath',
      timeColumn: 'observedAt',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      objStgConf: undefined,
    });
    expect(agenda.now).toHaveBeenCalledWith('clean-partition', {
      fdaId: 'fda42',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'day',
      objStgConf: undefined,
    });

    jest.useRealTimers();
  });

  test('checks accessibility with visibility before scheduling update', async () => {
    await putFDA('svc', 'fda42', 'public', '/servicepath');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
    );
    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
    );
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({
        fdaId: 'fda42',
        service: 'svc',
      }),
    );
  });

  test('validates the source query of a strict Postgres FDA before regenerating it', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      query: 'SELECT * FROM users',
      timeColumn: 'observedAt',
    });
    pgMocks.validatePostgresQuery.mockResolvedValueOnce({
      columns: ['id', 'observedAt'],
      fields: [
        { name: 'id', duckdbType: 'INTEGER' },
        { name: 'observedAt', duckdbType: 'TIMESTAMP' },
      ],
    });

    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(pgMocks.validatePostgresQuery).toHaveBeenCalledWith(
      {},
      'SELECT * FROM users',
      { timeColumn: 'observedAt', returnColumns: true },
    );
    expect(
      pgMocks.validatePostgresQuery.mock.invocationCallOrder[0],
    ).toBeLessThan(mongoMocks.regenerateFDA.mock.invocationCallOrder[0]);
    expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
  });

  test('does not regenerate the FDA when the source query is no longer valid', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      query: 'SELECT * FROM users',
      timeColumn: 'observedAt',
    });
    pgMocks.validatePostgresQuery.mockRejectedValueOnce(
      new FDAError(
        400,
        'InvalidParam',
        'Time column "observedAt" is not present in the SELECT clause of the FDA query. ',
      ),
    );

    await expect(
      putFDA('svc', 'fda42', undefined, '/servicepath'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
    });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('keeps the stored schema of unchecked Postgres FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      query: 'SELECT * FROM users',
      validationMode: 'unchecked',
    });

    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(pgMocks.validatePostgresQuery).not.toHaveBeenCalled();
    expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({ fdaId: 'fda42' }),
    );
  });

  test('keeps the stored schema of Mongo FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      servicePath: '/servicepath',
      visibility: 'public',
      datasourceId: 'mongo-ds',
      query: { collection: 'events', projection: { device: 1 } },
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });

    await putFDA('svc', 'fda42', undefined, '/servicepath');

    expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
    expect(mongoMocks.regenerateFDA).toHaveBeenCalled();
  });

  test('throws when trying to manually refresh a fresh-only FDA', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: false,
      servicePath: '/servicepath',
      visibility: 'public',
    });

    await expect(
      putFDA('svc', 'fda42', undefined, '/servicepath'),
    ).rejects.toMatchObject({
      status: 409,
      type: 'FDAOnlyFresh',
    });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(agenda.now).not.toHaveBeenCalled();
  });
});

describe('putFDA timeColumn validation', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    pgMocks.validatePostgresQuery.mockReset();
    mongoMocks.retrieveFDA.mockReset();
    mongoMocks.retrieveDatasource.mockReset();
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda42',
      cached: true,
      datasourceId: 'default',
      servicePath: '/servicepath',
      query: 'SELECT id FROM users',
      timeColumn: 'old_time',
      validationMode: 'strict',
    });
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
  });

  test('validates the updated timeColumn against the strict Postgres source query', async () => {
    pgMocks.validatePostgresQuery.mockRejectedValueOnce(
      new FDAError(
        400,
        'InvalidParam',
        'Time column "missing_time" is not present in the SELECT clause of the FDA query.',
      ),
    );

    const error = await putFDA('svc', 'fda42', undefined, '/servicepath', {
      timeColumn: 'missing_time',
    }).catch((err) => err);

    expect(error).toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
    });
    expect(error.message).toContain('"missing_time"');

    expect(pgMocks.validatePostgresQuery).toHaveBeenCalledWith(
      {},
      'SELECT id FROM users',
      { timeColumn: 'missing_time', returnColumns: true },
    );
    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });

  test('keeps InvalidParam when the source query fails and the body does not affect it', async () => {
    pgMocks.validatePostgresQuery.mockRejectedValueOnce(
      new FDAError(
        400,
        'InvalidParam',
        'Time column "old_time" is not present in the SELECT clause of the FDA query.',
      ),
    );

    await expect(
      putFDA('svc', 'fda42', undefined, '/servicepath', {
        description: 'only the description',
      }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidParam' });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });

  test('validates the updated timeColumn against the Mongo query projection', async () => {
    mongoMocks.retrieveFDA.mockResolvedValueOnce({
      fdaId: 'fda42',
      cached: true,
      datasourceId: 'mongo-ds',
      servicePath: '/servicepath',
      query: {
        collection: 'events',
        filter: {},
        projection: { device: 1 },
      },
      validationMode: 'strict',
    });
    mongoMocks.retrieveDatasource.mockResolvedValueOnce({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: { uri: 'mongodb://mongo:27017', database: 'svc' },
    });

    await expect(
      putFDA('svc', 'fda42', undefined, '/servicepath', {
        timeColumn: 'observedAt',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
      message: expect.stringContaining(
        'Mongo FDA timeColumn must be included in projection',
      ),
    });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });
});

describe('putFDA with update body', () => {
  const agenda = {
    now: jest.fn(),
    create: jest.fn(),
    cancel: jest.fn(),
  };
  const storedFDA = {
    fdaId: 'fda42',
    cached: true,
    datasourceId: 'default',
    servicePath: '/servicepath',
    visibility: 'public',
    query: 'SELECT id, observedAt FROM users',
    timeColumn: 'observedAt',
    validationMode: 'unchecked',
    refreshPolicy: { type: 'none' },
    objStgConf: {},
  };

  beforeEach(() => {
    jest.clearAllMocks();
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    agenda.cancel.mockResolvedValue(undefined);
    agenda.create.mockImplementation((name, data) => ({
      name,
      data,
      unique: jest.fn().mockReturnThis(),
      repeatEvery: jest.fn().mockReturnThis(),
      priority: jest.fn().mockReturnThis(),
      save: jest.fn().mockResolvedValue(undefined),
    }));
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockReset().mockResolvedValue([]);
    awsMocks.listObjectsWithSize.mockReset().mockResolvedValue([]);
    awsMocks.dropFiles.mockResolvedValue(undefined);
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
    mongoMocks.retrieveFDA.mockReset().mockResolvedValue(storedFDA);
    mongoMocks.retrieveDatasource.mockReset().mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
    mongoMocks.regenerateFDA
      .mockReset()
      .mockImplementation((service, fdaId, servicePath, setFields) =>
        Promise.resolve({ ...storedFDA, ...setFields }),
      );
  });

  afterEach(() => {
    mongoMocks.retrieveFDA.mockReset();
    mongoMocks.regenerateFDA.mockReset();
  });

  test('without updates keeps the plain regeneration', async () => {
    await putFDA('svc', 'fda42', 'public', '/servicepath', {});

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
    );
    expect(agenda.cancel).not.toHaveBeenCalled();
    expect(agenda.create).not.toHaveBeenCalled();
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('switching to onDemand marks the FDA as lazy and schedules no recurring job', async () => {
    const refreshPolicy = {
      type: 'onDemand',
      params: { maxAge: '15 minutes' },
    };

    await putFDA('svc', 'fda42', 'public', '/servicepath', { refreshPolicy });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { refreshPolicy, lazy: true },
      [],
    );
    expect(agenda.cancel).toHaveBeenCalled();
    expect(agenda.create).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('stores description changes without rescheduling jobs', async () => {
    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      description: 'new description',
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { description: 'new description' },
      [],
    );
    expect(agenda.cancel).not.toHaveBeenCalled();
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('does not write anything when the FDA visibility does not match', async () => {
    await expect(
      putFDA('svc', 'fda42', 'private', '/servicepath', {
        description: 'new description',
      }),
    ).rejects.toMatchObject({ status: 403, type: 'VisibilityMismatch' });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });

  test('does not wrap a missing FDA as an invalid body', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(null);

    await expect(
      putFDA('svc', 'fda42', undefined, '/servicepath', {
        description: 'new description',
      }),
    ).rejects.toMatchObject({ status: 404, type: 'FDANotFound' });
  });

  test('recreates recurring jobs when the refresh policy changes', async () => {
    const refreshPolicy = {
      type: 'interval',
      params: { refreshInterval: '1 hour' },
    };

    await putFDA('svc', 'fda42', 'public', '/servicepath', { refreshPolicy });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { refreshPolicy },
      [],
    );
    expect(agenda.cancel).toHaveBeenCalledTimes(3);
    expect(agenda.create).toHaveBeenCalledWith(
      'refresh-fda-recurring',
      expect.objectContaining({
        fdaId: 'fda42',
        refreshPolicy,
      }),
    );
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({ refreshPolicy }),
    );
  });

  test('only cancels recurring jobs when the refresh policy changes to none', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '1 hour' },
      },
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      refreshPolicy: { type: 'none' },
    });

    expect(agenda.cancel).toHaveBeenCalledTimes(3);
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('merges a compression change without rebuilding storage', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      objStgConf: { partition: 'month' },
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      objStgConf: { compression: true },
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { objStgConf: { partition: 'month', compression: true } },
      [],
    );
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
    expect(agenda.cancel).toHaveBeenCalledTimes(3);
  });

  test('rebuilds storage when the partition changes', async () => {
    awsMocks.listObjectsWithSize.mockResolvedValueOnce([
      { key: 'servicepath/fda42.parquet', size: 10 },
      { key: 'servicepath/fda42_other.parquet', size: 20 },
    ]);

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      objStgConf: { partition: 'month' },
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { objStgConf: { partition: 'month' } },
      ['lastFetch', 'lastFetchStartedAt'],
    );
    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, expect.any(String), [
      'servicepath/fda42.parquet',
    ]);
    expect(mongoMocks.regenerateFDA.mock.invocationCallOrder[0]).toBeLessThan(
      awsMocks.dropFiles.mock.invocationCallOrder[0],
    );
    expect(agenda.cancel.mock.invocationCallOrder[0]).toBeLessThan(
      awsMocks.dropFiles.mock.invocationCallOrder[0],
    );
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({ objStgConf: { partition: 'month' } }),
    );
  });

  test('rebuilds storage when the timeColumn of a partitioned FDA changes', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      objStgConf: { partition: 'month' },
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      timeColumn: 'createdAt',
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { timeColumn: 'createdAt' },
      ['lastFetch', 'lastFetchStartedAt'],
    );
  });

  test('marks the FDA as failed when the rebuild cannot drop the storage', async () => {
    awsMocks.listObjectsWithSize.mockRejectedValueOnce(new Error('s3 down'));

    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', {
        objStgConf: { partition: 'month' },
      }),
    ).rejects.toThrow('s3 down');

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({ fdaId: 'fda42', status: 'failed' }),
    );
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test.each([
    [
      'a null timeColumn with a window policy',
      {
        timeColumn: null,
        refreshPolicy: {
          type: 'window',
          params: { refreshInterval: '1 day', fetchSize: 'day' },
        },
      },
      'timeColumn is required',
    ],
    [
      'a windowSize without partition',
      {
        refreshPolicy: {
          type: 'window',
          params: {
            refreshInterval: '1 day',
            fetchSize: 'day',
            windowSize: 'month',
          },
        },
      },
      'windowSize requires objStgConf.partition',
    ],
    [
      'a partition without timeColumn',
      { timeColumn: null, objStgConf: { partition: 'month' } },
      'timeColumn is required when using partitioning',
    ],
    [
      'an unknown objStgConf field',
      { objStgConf: { format: 'csv' } },
      'Unknown objStgConf fields: format',
    ],
    [
      'an invalid partition type',
      { objStgConf: { partition: 'hour' } },
      'Invalid partition type "hour"',
    ],
    [
      'a non boolean compression',
      { objStgConf: { compression: 'yes' } },
      'objStgConf.compression must be a boolean',
    ],
    [
      'a non object refreshPolicy',
      { refreshPolicy: 'interval' },
      'refreshPolicy must be a JSON object',
    ],
    [
      'a null description',
      { description: null },
      'description must be a string',
    ],
  ])('rejects %s', async (_, updates, message) => {
    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', updates),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
      message: expect.stringContaining(message),
    });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });

  test('updates maxDownloads keeping the stored expiration', async () => {
    const expirationDate = new Date('2100-01-01T00:00:00.000Z');
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      downloadPolicy: { maxDownloads: 1, expirationDate },
      downloadsUsed: 1,
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      maxDownloads: 5,
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { downloadPolicy: { maxDownloads: 5, expirationDate } },
      [],
    );
    expect(agenda.cancel).not.toHaveBeenCalled();
  });

  test('counts a validityPeriod update from now', async () => {
    jest.useFakeTimers({ now: new Date('2026-10-22T00:00:00.000Z') });

    try {
      await putFDA('svc', 'fda42', 'public', '/servicepath', {
        validityPeriod: '7 days',
      });
    } finally {
      jest.useRealTimers();
    }

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      {
        downloadPolicy: {
          expirationDate: new Date('2026-10-29T00:00:00.000Z'),
        },
      },
      [],
    );
  });

  test('removes a single download limit when it is set to null', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      downloadPolicy: {
        maxDownloads: 3,
        expirationDate: new Date('2100-01-01T00:00:00.000Z'),
      },
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      expirationDate: null,
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { downloadPolicy: { maxDownloads: 3 } },
      [],
    );
  });

  test('removes the download policy when every limit is set to null', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      downloadPolicy: { maxDownloads: 3 },
    });

    await putFDA('svc', 'fda42', 'public', '/servicepath', {
      maxDownloads: null,
      expirationDate: null,
    });

    expect(mongoMocks.regenerateFDA).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      {},
      ['downloadPolicy'],
    );
  });

  test.each([
    [{ maxDownloads: 0 }, 'maxDownloads must be a positive safe integer'],
    [
      { expirationDate: '2100-01-01T00:00:00Z', validityPeriod: '7 days' },
      'Specify expirationDate or validityPeriod, not both',
    ],
    [
      { expirationDate: '2000-01-01T00:00:00Z' },
      'expirationDate must be in the future',
    ],
  ])('rejects the download policy update %o', async (updates, message) => {
    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', updates),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
      message: expect.stringContaining(message),
    });

    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
  });

  test('rejects storage rebuilds for upload FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      query: null,
      datasourceId: null,
    });

    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', {
        objStgConf: { partition: 'month' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
      message: expect.stringContaining('Upload FDAs cannot change'),
    });
  });

  test('stores the new values of upload FDAs without regenerating them', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      query: null,
      datasourceId: null,
    });
    mongoMocks.updateFDAFields.mockResolvedValueOnce({
      ...storedFDA,
      status: 'completed',
    });

    const result = await putFDA('svc', 'fda42', 'public', '/servicepath', {
      maxDownloads: 5,
    });

    expect(result).toEqual({ regenerated: false, status: 'completed' });
    expect(mongoMocks.updateFDAFields).toHaveBeenCalledWith(
      'svc',
      'fda42',
      '/servicepath',
      { downloadPolicy: { maxDownloads: 5 } },
      [],
    );
    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('rejects regenerating upload FDAs without a body', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      query: null,
      datasourceId: null,
    });

    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', {}),
    ).rejects.toMatchObject({
      status: 409,
      type: 'FDAUploadNotRegenerable',
    });
    expect(mongoMocks.retrieveDatasource).not.toHaveBeenCalled();
    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('rejects objStgConf changes on upload FDAs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      ...storedFDA,
      query: null,
      datasourceId: null,
    });

    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', {
        objStgConf: { compression: true },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidUpdateBody',
      message: expect.stringContaining('Upload FDAs cannot change'),
    });
    expect(mongoMocks.updateFDAFields).not.toHaveBeenCalled();
  });

  test('reports that query FDAs are regenerated', async () => {
    await expect(
      putFDA('svc', 'fda42', 'public', '/servicepath', {
        description: 'new description',
      }),
    ).resolves.toEqual({ regenerated: true });
    expect(mongoMocks.updateFDAFields).not.toHaveBeenCalled();
  });
});

describe('datasource service helpers', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    pgMocks.runPgQuery.mockResolvedValue([{ ok: 1 }]);
    pgMocks.validatePostgresDatasourceConnection.mockImplementation(
      async (dsConfig) => {
        try {
          await pgMocks.runPgQuery(dsConfig, 'SELECT 1', []);
        } catch (error) {
          throw new FDAError(
            400,
            'InvalidDatasourceConnection',
            `Could not connect to datasource: ${error.message}`,
          );
        }
      },
    );
    mongoMocks.validateMongoDatasourceConnection.mockResolvedValue(undefined);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
    });
    mongoMocks.countFDAsUsingDatasource.mockResolvedValue(0);
  });

  test('validates datasource connection before creating datasource', async () => {
    const dsConfig = {
      username: 'u',
      password: 'p',
      host: 'h',
      port: 5432,
      database: 'svc',
    };

    await createDatasourceForService('svc', 'default', 'postgres', dsConfig);

    expect(pgMocks.runPgQuery).toHaveBeenCalledWith(dsConfig, 'SELECT 1', []);
    expect(mongoMocks.createDatasource).toHaveBeenCalledWith(
      'svc',
      'default',
      'postgres',
      dsConfig,
    );
  });

  test('rejects datasource creation when connection validation fails', async () => {
    pgMocks.runPgQuery.mockRejectedValueOnce(new Error('password auth failed'));

    await expect(
      createDatasourceForService('svc', 'default', 'postgres', {
        username: 'u',
        password: 'bad',
        host: 'h',
        port: 5432,
        database: 'svc',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDatasourceConnection',
    });

    expect(mongoMocks.createDatasource).not.toHaveBeenCalled();
  });

  test('validates mongodb datasource connection before creating datasource', async () => {
    const dsConfig = {
      uri: 'mongodb://mongo:27017',
      database: 'svc',
    };

    await createDatasourceForService('svc', 'mongo-ds', 'mongodb', dsConfig);

    expect(mongoMocks.validateMongoDatasourceConnection).toHaveBeenCalledWith(
      dsConfig,
    );
    expect(pgMocks.runPgQuery).not.toHaveBeenCalled();
    expect(mongoMocks.createDatasource).toHaveBeenCalledWith(
      'svc',
      'mongo-ds',
      'mongodb',
      dsConfig,
    );
  });

  test('validates merged datasource config before updating datasource', async () => {
    const nextConfig = {
      username: 'u2',
      password: 'p2',
      host: 'h2',
      port: 5432,
      database: 'svc2',
    };

    await updateDatasourceForService('svc', 'default', undefined, nextConfig);

    expect(pgMocks.runPgQuery).toHaveBeenCalledWith(nextConfig, 'SELECT 1', []);
    expect(mongoMocks.updateDatasource).toHaveBeenCalledWith(
      'svc',
      'default',
      undefined,
      nextConfig,
    );
  });

  test('blocks datasource deletion while any FDA uses it', async () => {
    mongoMocks.countFDAsUsingDatasource.mockResolvedValueOnce(2);

    await expect(
      deleteDatasourceForService('svc', 'default'),
    ).rejects.toMatchObject({
      status: 409,
      type: 'DatasourceInUse',
    });

    expect(mongoMocks.removeDatasource).not.toHaveBeenCalled();
  });
});

//
describe('processFDAAsync', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.listObjectsWithSize.mockReset().mockResolvedValue([]);
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    awsMocks.newUpload.mockReturnValue({
      done: jest.fn().mockResolvedValue(undefined),
    });
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.toParquet.mockResolvedValue(undefined);
    pgMocks.uploadTable.mockResolvedValue(undefined);
    mongoMocks.updateFDAStatus.mockResolvedValue(true);
    mongoMocks.claimFDAForFetch.mockResolvedValue(true);
    mongoMocks.renewFetchLock.mockResolvedValue(true);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
    });
  });

  test('updates status through successful async FDA processing lifecycle', async () => {
    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

    expect(mongoMocks.claimFDAForFetch).toHaveBeenCalledWith({
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      owner: expect.any(String),
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenNthCalledWith(1, {
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      progress: 20,
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenNthCalledWith(2, {
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      status: 'transforming',
      progress: 60,
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenNthCalledWith(3, {
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      status: 'uploading',
      progress: 80,
    });

    expect(mongoMocks.updateFDAStatus).toHaveBeenNthCalledWith(4, {
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      status: 'completed',
      progress: 100,
      lastRefresh: { durationMs: expect.any(Number), bytesFetched: 0 },
      fetchLockOwner: expect.any(String),
    });
  });

  test('persists measured storage and extracted bytes after a successful fetch', async () => {
    pgMocks.uploadTable.mockResolvedValueOnce(456);
    awsMocks.listObjectsWithSize.mockResolvedValueOnce([
      { key: 'servicepath/fda1.parquet', size: 123 },
    ]);
    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');
    expect(mongoMocks.updateFDAStorage).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      {
        bytes: 123,
        objects: 1,
        partitions: 0,
        measuredAt: expect.any(Date),
      },
    );
    expect(mongoMocks.updateFDAStatus).toHaveBeenLastCalledWith(
      expect.objectContaining({
        status: 'completed',
        lastRefresh: { durationMs: expect.any(Number), bytesFetched: 456 },
      }),
    );
  });

  test('derives the persisted schema from the materialized Parquet once ingestion succeeds', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: 'label', column_type: 'VARCHAR' },
        { column_name: 'temperature', column_type: 'DOUBLE' },
        { column_name: 'observedAt', column_type: 'TIMESTAMP' },
      ],
    });
    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun });

    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

    expect(describeRun).toHaveBeenCalledWith(
      "DESCRIBE SELECT * FROM read_parquet('s3://svc/servicepath/fda1.parquet')",
    );
    expect(mongoMocks.updateFDASchema).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
      [
        { name: 'label', type: 'VARCHAR' },
        { name: 'temperature', type: 'DOUBLE' },
        { name: 'observedAt', type: 'TIMESTAMP' },
      ],
    );
  });

  test('derives the schema of partitioned FDAs from the union of every partition', async () => {
    const describeRun = jest.fn().mockResolvedValue({
      getRowObjectsJson: () => [
        { column_name: 'id', column_type: 'BIGINT' },
        { column_name: 'observed_at', column_type: 'TIMESTAMP' },
        { column_name: 'email', column_type: 'VARCHAR' },
      ],
    });
    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun });
    awsMocks.listObjects.mockResolvedValueOnce([]).mockResolvedValueOnce([]);

    await processFDAAsync(
      'fda1',
      'SELECT 1',
      'svc',
      '/servicepath',
      'observed_at',
      { type: 'none' },
      { partition: 'day' },
    );

    expect(describeRun).toHaveBeenCalledWith(
      "DESCRIBE SELECT * FROM read_parquet('s3://svc/servicepath/fda1.parquet/**/*.parquet', hive_partitioning = false, union_by_name = true)",
    );
  });

  describe('source schema changes in strict Postgres FDAs', () => {
    const storedFDA = {
      query: 'SELECT * FROM public.events',
      timeColumn: 'observed_at',
      schema: [
        { name: 'id', type: 'INTEGER' },
        { name: 'observed_at', type: 'TIMESTAMPTZ' },
      ],
    };
    const windowPolicy = {
      type: 'window',
      params: {
        refreshInterval: '1 day',
        fetchSize: 'day',
        windowSize: 'week',
      },
    };
    const canonicalTypes = { TIMESTAMPTZ: 'TIMESTAMP WITH TIME ZONE' };

    function createDuckDBConnection() {
      return {
        run: jest.fn((sql) => {
          const castTypes = [...sql.matchAll(/CAST\(NULL AS (.+?)\) AS c\d+/g)];
          const rows = castTypes.map(([, type]) => ({
            column_type: canonicalTypes[type] ?? type,
          }));
          return Promise.resolve({ getRowObjectsJson: () => rows });
        }),
      };
    }

    function mockSourceFields(fields) {
      pgMocks.validatePostgresQuery.mockResolvedValueOnce({
        columns: fields.map(({ name }) => name),
        fields,
      });
    }

    beforeEach(() => {
      dbMocks.getDBConnection
        .mockReset()
        .mockImplementation(() => Promise.resolve(createDuckDBConnection()));
      dbMocks.copyQueryToParquet.mockResolvedValue(undefined);
      mongoMocks.retrieveFDA.mockResolvedValue(storedFDA);
      awsMocks.listObjects.mockReset().mockResolvedValue([]);
    });

    afterEach(() => {
      mongoMocks.retrieveFDA.mockReset();
    });

    test('reads CSV text containing commas when the first quoted value is outside the dialect sample', async () => {
      const { DuckDBInstance } = await import('@duckdb/node-api');
      const schema = [
        ...storedFDA.schema,
        { name: 'description', type: 'VARCHAR' },
      ];
      mongoMocks.retrieveFDA.mockResolvedValue({ ...storedFDA, schema });
      mockSourceFields(
        schema.map(({ name, type }) => ({ name, duckdbType: type })),
      );

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
      );

      const sourceQuery = dbMocks.copyQueryToParquet.mock.calls[0][1];
      expect(sourceQuery).toContain('read_csv(');
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fda-csv-sample-'));
      const csvPath = path.join(tmpDir, 'source.csv');
      const plainRowCount = 100000;
      const description = 'Modo Calidad Aire, gas CO2';
      const instance = await DuckDBInstance.create(':memory:');
      const connection = await instance.connect();

      try {
        fs.writeFileSync(
          csvPath,
          'id,observed_at,description\n' +
            '1,2026-06-19 09:00:00+02,plain text\n'.repeat(plainRowCount) +
            `2,2026-06-19 09:00:00+02,"${description}"\n`,
        );
        const localQuery = sourceQuery.replace(
          /'s3:\/\/[^']*'/,
          `'${csvPath.replaceAll("'", "''")}'`,
        );

        const result = await connection.runAndReadAll(localQuery);
        const rows = result.getRowObjects();
        expect(rows).toHaveLength(plainRowCount + 1);
        expect(rows.at(-1)).toMatchObject({ id: 2, description });
      } finally {
        connection.closeSync();
        instance.closeSync();
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });

    test('keeps the incremental refresh when the source schema only differs in type aliases', async () => {
      mockSourceFields([
        { name: 'id', duckdbType: 'INTEGER' },
        { name: 'observed_at', duckdbType: 'TIMESTAMP WITH TIME ZONE' },
      ]);

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
      );

      expect(pgMocks.uploadTable).toHaveBeenCalledWith(
        {},
        'svc',
        expect.anything(),
        'SELECT incremental',
        'servicepath/fda1',
      );
      expect(dbMocks.copyQueryToParquet.mock.calls[0][1]).not.toContain(
        'extra',
      );
    });

    test('rebuilds the whole window with the new schema when a column is added', async () => {
      mockSourceFields([
        { name: 'id', duckdbType: 'INTEGER' },
        { name: 'observed_at', duckdbType: 'TIMESTAMPTZ' },
        { name: 'extra', duckdbType: 'VARCHAR' },
      ]);

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
      );

      expect(pgMocks.uploadTable).toHaveBeenCalledWith(
        {},
        'svc',
        expect.anything(),
        expect.stringMatching(
          /^SELECT \* FROM \(SELECT \* FROM public\.events\) q WHERE observed_at >= TIMESTAMP '.*' AND observed_at < NOW\(\)$/,
        ),
        'servicepath/fda1',
      );
      expect(dbMocks.copyQueryToParquet.mock.calls[0][1]).toContain(
        "'extra': 'VARCHAR'",
      );
    });

    test('detects a renamed column even when the column count does not change', async () => {
      mockSourceFields([
        { name: 'identifier', duckdbType: 'INTEGER' },
        { name: 'observed_at', duckdbType: 'TIMESTAMPTZ' },
      ]);

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
      );

      expect(pgMocks.uploadTable.mock.calls[0][3]).not.toBe(
        'SELECT incremental',
      );
      expect(dbMocks.copyQueryToParquet.mock.calls[0][1]).toContain(
        "'identifier': 'INTEGER'",
      );
    });

    test('logs a reordering as the reason of the rebuild when only the column order changes', async () => {
      mockSourceFields([
        { name: 'observed_at', duckdbType: 'TIMESTAMPTZ' },
        { name: 'id', duckdbType: 'INTEGER' },
      ]);
      const requestLogger = {
        info: jest.fn(),
        warn: jest.fn(),
        error: jest.fn(),
        debug: jest.fn(),
      };

      await runWithLogger(requestLogger, () =>
        processFDAAsync(
          'fda1',
          'SELECT incremental',
          'svc',
          '/servicepath',
          'observed_at',
          windowPolicy,
        ),
      );

      expect(pgMocks.uploadTable.mock.calls[0][3]).not.toBe(
        'SELECT incremental',
      );
      expect(requestLogger.warn).toHaveBeenCalledWith(
        {
          fdaId: 'fda1',
          added: [],
          removed: [],
          retyped: [],
          reordered: true,
        },
        'Source schema changed, rebuilding the whole FDA',
      );
    });

    test('drops the partitions that the rebuild does not rewrite', async () => {
      mockSourceFields([
        { name: 'id', duckdbType: 'INTEGER' },
        { name: 'observed_at', duckdbType: 'TIMESTAMPTZ' },
        { name: 'extra', duckdbType: 'VARCHAR' },
      ]);
      awsMocks.listObjects.mockImplementation((client, bucket, prefix) =>
        Promise.resolve(
          prefix.startsWith('tmp/')
            ? [
                'tmp/servicepath/fda1.parquet/year=2026/month=9/day=29/data_0.parquet',
              ]
            : [
                'servicepath/fda1.parquet/year=2026/month=9/day=25/data_0.parquet',
                'servicepath/fda1.parquet/year=2026/month=9/day=29/data_0.parquet',
              ],
        ),
      );

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
        { partition: 'day' },
      );

      expect(awsMocks.listObjects).toHaveBeenCalledWith(
        {},
        'svc',
        'servicepath/fda1.parquet/',
      );
      expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
        'servicepath/fda1.parquet/year=2026/month=9/day=25/data_0.parquet',
      ]);
    });

    test('drops the stale files of the partitions that an incremental refresh rewrites', async () => {
      mockSourceFields([
        { name: 'id', duckdbType: 'INTEGER' },
        { name: 'observed_at', duckdbType: 'TIMESTAMPTZ' },
      ]);
      awsMocks.listObjects.mockImplementation((client, bucket, prefix) =>
        Promise.resolve(
          prefix.startsWith('tmp/')
            ? [
                'tmp/servicepath/fda1.parquet/year=2026/month=9/day=29/data_0.parquet',
                'tmp/servicepath/fda1.parquet/year=2026/month=9/day=29/data_1.parquet',
              ]
            : [
                'servicepath/fda1.parquet/year=2026/month=9/day=25/data_0.parquet',
                'servicepath/fda1.parquet/year=2026/month=9/day=29/data_0.parquet',
                'servicepath/fda1.parquet/year=2026/month=9/day=29/data_1.parquet',
                'servicepath/fda1.parquet/year=2026/month=9/day=29/data_2.parquet',
              ],
        ),
      );

      await processFDAAsync(
        'fda1',
        'SELECT incremental',
        'svc',
        '/servicepath',
        'observed_at',
        windowPolicy,
        { partition: 'day' },
      );

      expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
        'servicepath/fda1.parquet/year=2026/month=9/day=29/data_2.parquet',
      ]);
    });

    test('fails the refresh when the time column is no longer in the source', async () => {
      pgMocks.validatePostgresQuery.mockRejectedValueOnce(
        new FDAError(
          400,
          'InvalidParam',
          'Time column "observed_at" is not present in the SELECT clause of the FDA query. ',
        ),
      );

      await expect(
        processFDAAsync(
          'fda1',
          'SELECT incremental',
          'svc',
          '/servicepath',
          'observed_at',
          windowPolicy,
        ),
      ).rejects.toMatchObject({ status: 400, type: 'InvalidParam' });

      expect(pgMocks.uploadTable).not.toHaveBeenCalled();
      expect(mongoMocks.updateFDAStatus).toHaveBeenLastCalledWith(
        expect.objectContaining({
          status: 'failed',
          error: expect.stringContaining('observed_at'),
        }),
      );
    });
  });

  test('does not derive a schema for FDAs created in unchecked mode', async () => {
    const describeRun = jest.fn();
    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({ run: describeRun });
    mongoMocks.retrieveFDA.mockResolvedValue({ validationMode: 'unchecked' });

    try {
      await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

      expect(describeRun).not.toHaveBeenCalled();
      expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
    } finally {
      mongoMocks.retrieveFDA.mockReset();
    }
  });

  test('keeps the previous schema and completes when the Parquet cannot be described', async () => {
    dbMocks.getDBConnection
      .mockReset()
      .mockResolvedValueOnce({})
      .mockResolvedValueOnce({
        run: jest.fn().mockRejectedValue(new Error('No files found')),
      });

    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

    expect(mongoMocks.updateFDASchema).not.toHaveBeenCalled();
    expect(mongoMocks.updateFDAStatus).toHaveBeenLastCalledWith({
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      status: 'completed',
      progress: 100,
      lastRefresh: { durationMs: expect.any(Number), bytesFetched: 0 },
      fetchLockOwner: expect.any(String),
    });
  });

  test('skips refresh without touching storage when FDA cannot be claimed for fetch', async () => {
    mongoMocks.claimFDAForFetch.mockResolvedValue(false);

    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

    expect(mongoMocks.updateFDAStatus).not.toHaveBeenCalled();
    expect(pgMocks.uploadTable).not.toHaveBeenCalled();
    expect(awsMocks.getS3Client).not.toHaveBeenCalled();
  });

  test('uses normalized bucket name while preserving original database name', async () => {
    await processFDAAsync('fda1', 'SELECT 1', 'service_name', '/servicepath');

    expect(pgMocks.uploadTable).toHaveBeenCalledWith(
      {},
      'service-name',
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      'SELECT 1',
      'servicepath/fda1',
    );
  });

  test('uses query as received', async () => {
    await processFDAAsync(
      'fda1',
      'SELECT id, observed_at FROM public.events',
      'svc',
      '/servicepath',
      'observed_at',
      {
        type: 'window',
        params: {
          refreshInterval: '1 hour',
          fetchSize: 'hour',
        },
      },
    );

    expect(pgMocks.uploadTable).toHaveBeenCalledWith(
      {},
      'svc',
      {
        username: 'u',
        password: 'p',
        host: 'h',
        port: 5432,
        database: 'svc',
      },
      expect.stringContaining('SELECT id, observed_at FROM public.events'),
      'servicepath/fda1',
    );
    expect(pgMocks.uploadTable.mock.calls[0][3]).toContain(
      'SELECT id, observed_at FROM public.events',
    );
  });

  test('marks FDA as failed, cleans tmp folder, and rethrows when upload fails', async () => {
    pgMocks.uploadTable.mockRejectedValue(new Error('upload failed'));
    awsMocks.listObjects.mockResolvedValue(['servicepath/fdaA.parquet']);

    await expect(
      processFDAAsync('fda2', 'SELECT 2', 'svc', '/servicepath'),
    ).rejects.toThrow('upload failed');

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith({
      service: 'svc',
      fdaId: 'fda2',
      servicePath: '/servicepath',
      status: 'failed',
      progress: 0,
      error: 'upload failed',
      fetchLockOwner: expect.any(String),
    });
    expect(awsMocks.getS3Client).toHaveBeenCalled();
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fdaA.parquet',
    );
  });

  test('marks FDA as failed with StorageQuotaExceeded and removes staging objects when the bucket quota is exceeded', async () => {
    pgMocks.uploadTable.mockRejectedValue(
      Object.assign(new Error('Bucket quota exceeded'), {
        Code: 'XMinioAdminBucketQuotaExceeded',
      }),
    );
    awsMocks.listObjects.mockResolvedValue([
      'tmp/servicepath/fda2.parquet/data_0.parquet',
    ]);

    await expect(
      processFDAAsync('fda2', 'SELECT 2', 'svc', '/servicepath'),
    ).rejects.toMatchObject({ status: 507, type: 'StorageQuotaExceeded' });

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith({
      service: 'svc',
      fdaId: 'fda2',
      servicePath: '/servicepath',
      status: 'failed',
      progress: 0,
      error: expect.stringContaining('Storage quota exceeded for bucket "svc"'),
      fetchLockOwner: expect.any(String),
    });
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda2.csv',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fda2.parquet',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fda2.parquet/data_0.parquet',
    );
  });

  test('logs at info when cleaning the temporary files of a failed fetch', async () => {
    pgMocks.uploadTable.mockRejectedValue(new Error('upload failed'));
    awsMocks.listObjects.mockResolvedValue([]);
    const requestLogger = {
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      debug: jest.fn(),
    };

    await expect(
      runWithLogger(requestLogger, () =>
        processFDAAsync('fda2', 'SELECT 2', 'svc', '/servicepath'),
      ),
    ).rejects.toThrow();

    expect(requestLogger.info).toHaveBeenCalledWith(
      { bucket: 'svc', tmpPath: 'tmp/servicepath/fda2.parquet' },
      'Cleaning temporary files in S3',
    );
  });

  test('keeps the original error when cleaning the objects of a failed fetch also fails', async () => {
    pgMocks.uploadTable.mockRejectedValue(new Error('upload failed'));
    awsMocks.dropFile.mockRejectedValue(new Error('cleanup exploded'));

    await expect(
      processFDAAsync('fda2', 'SELECT 2', 'svc', '/servicepath'),
    ).rejects.toThrow('upload failed');

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({ status: 'failed', error: 'upload failed' }),
    );
  });

  test('publishes a non partitioned parquet from tmp only after it was fully written', async () => {
    await processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath');

    expect(dbMocks.toParquet).toHaveBeenCalledWith(
      {},
      'svc/servicepath/fda1.csv',
      'svc/tmp/servicepath/fda1.parquet',
      undefined,
      undefined,
      undefined,
    );
    expect(awsMocks.moveObject).toHaveBeenCalledWith(
      {},
      'svc',
      'svc/tmp/servicepath/fda1.parquet',
      'servicepath/fda1.parquet',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fda1.parquet',
    );
  });

  test('reports StorageQuotaExceeded and removes the staging objects when the quota is hit while publishing partitions', async () => {
    awsMocks.listObjects.mockImplementation((client, bucket, prefix) =>
      Promise.resolve(
        prefix.startsWith('tmp/')
          ? [
              'tmp/servicepath/fda1.parquet/year=2026/month=1/day=1/data_0.parquet',
              'tmp/servicepath/fda1.parquet/year=2026/month=1/day=2/data_0.parquet',
            ]
          : [],
      ),
    );
    awsMocks.moveObject
      .mockResolvedValueOnce(undefined)
      .mockRejectedValueOnce(
        new FDAError(
          507,
          'StorageQuotaExceeded',
          'Storage quota exceeded for bucket "svc".',
        ),
      );

    await expect(
      processFDAAsync(
        'fda1',
        'SELECT 1',
        'svc',
        '/servicepath',
        'observed_at',
        undefined,
        { partition: 'day' },
      ),
    ).rejects.toMatchObject({ status: 507, type: 'StorageQuotaExceeded' });

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'failed',
        error: expect.stringContaining('Storage quota exceeded'),
      }),
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fda1.parquet/year=2026/month=1/day=2/data_0.parquet',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.csv',
    );
  });

  test('does not touch the published parquet when writing the new one fails', async () => {
    dbMocks.toParquet.mockRejectedValueOnce(
      new FDAError(507, 'StorageQuotaExceeded', 'quota'),
    );

    await expect(
      processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath'),
    ).rejects.toMatchObject({ status: 507 });

    expect(awsMocks.moveObject).not.toHaveBeenCalled();
    expect(awsMocks.dropFile).not.toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda1.parquet',
    );
  });

  test('uploads Mongo datasource rows as CSV before parquet conversion', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });
    mongoMocks.retrieveFDA.mockResolvedValue({
      fdaId: 'fda_mongo_cached',
      query: {
        collection: 'events',
        filter: {},
        projection: {
          device: 1,
          status: 1,
        },
      },
      cached: true,
      servicePath: '/servicepath',
    });
    const reader = {
      columns: ['device', 'status'],
      readNextChunk: jest
        .fn()
        .mockResolvedValueOnce([
          { device: 'dev-1', status: 'ok' },
          { device: 'dev-2', status: 'warn' },
        ])
        .mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.createMongoCursorReader.mockResolvedValueOnce(reader);

    let uploadBody;
    awsMocks.newUpload.mockImplementationOnce((client, bucket, path, body) => {
      uploadBody = body;
      body.write = jest.fn(body.write.bind(body));
      body.once = jest.fn(body.once.bind(body));
      body.end = jest.fn(body.end.bind(body));
      body.destroy = jest.fn(body.destroy.bind(body));

      return {
        done: jest.fn().mockResolvedValue(undefined),
      };
    });

    await processFDAAsync(
      'fda_mongo_cached',
      {
        collection: 'events',
        filter: { status: 'ok' },
        projection: {
          device: 1,
          status: 1,
        },
      },
      'svc',
      '/servicepath',
      undefined,
      { type: 'none' },
      undefined,
      'mongo-ds',
    );

    // The query passed to processFDAAsync (the job payload) is what gets read from Mongo,
    // not whatever is currently persisted as fda.query (mocked above with a different filter).
    expect(mongoMocks.createMongoCursorReader).toHaveBeenCalledWith(
      {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
      {
        collection: 'events',
        filter: { status: 'ok' },
        projection: {
          device: 1,
          status: 1,
        },
      },
      { limit: undefined },
    );
    expect(awsMocks.newUpload).toHaveBeenCalledWith(
      {},
      'svc',
      'servicepath/fda_mongo_cached.csv',
      expect.anything(),
      5,
      1,
    );
    expect(uploadBody).toBeDefined();
    expect(uploadBody.write).toHaveBeenCalledWith('device,status\n');
    expect(uploadBody.write).toHaveBeenCalledWith('dev-1,ok\n');
    expect(uploadBody.write).toHaveBeenCalledWith('dev-2,warn\n');
    expect(uploadBody.end).toHaveBeenCalled();
    expect(mongoMocks.updateFDAStatus).toHaveBeenLastCalledWith(
      expect.objectContaining({
        lastRefresh: {
          durationMs: expect.any(Number),
          bytesFetched: Buffer.byteLength(
            'device,status\ndev-1,ok\ndev-2,warn\n',
          ),
        },
      }),
    );
    expect(reader.close).toHaveBeenCalled();
    expect(dbMocks.toParquet).toHaveBeenCalledWith(
      {},
      'svc/servicepath/fda_mongo_cached.csv',
      'svc/tmp/servicepath/fda_mongo_cached.parquet',
      undefined,
      undefined,
      undefined,
    );
  });

  test('processes a Mongo window refresh job by forwarding the already-windowed query unchanged', async () => {
    // Windowing happens once, when the job is scheduled (resolveRefreshQueries); processFDAAsync
    // just executes whatever query the job payload carries, windowed or not.
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });
    const reader = {
      columns: ['status'],
      readNextChunk: jest.fn().mockResolvedValueOnce([]),
      close: jest.fn().mockResolvedValue(undefined),
    };
    mongoMocks.createMongoCursorReader.mockResolvedValueOnce(reader);
    awsMocks.newUpload.mockReturnValueOnce({
      done: jest.fn().mockResolvedValue(undefined),
    });

    const windowedQuery = {
      collection: 'events',
      filter: {
        $and: [
          { status: 'ok' },
          {
            $expr: {
              $and: [
                {
                  $gte: ['$timeinstant', new Date('2026-07-20T23:00:00.000Z')],
                },
                { $lt: ['$timeinstant', '$$NOW'] },
              ],
            },
          },
        ],
      },
    };

    await processFDAAsync(
      'fda_mongo_cached',
      windowedQuery,
      'svc',
      '/servicepath',
      'timeinstant',
      {
        type: 'window',
        params: {
          refreshInterval: '1 hour',
          fetchSize: 'hour',
        },
      },
      undefined,
      'mongo-ds',
    );

    expect(mongoMocks.createMongoCursorReader).toHaveBeenCalledWith(
      { uri: 'mongodb://mongo:27017', database: 'svc' },
      windowedQuery,
      { limit: undefined },
    );
  });
});

describe('deleteFDA', () => {
  const agenda = {
    cancel: jest.fn(),
  };

  beforeEach(() => {
    jest.clearAllMocks();
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.cancel.mockResolvedValue(undefined);
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    awsMocks.listObjectsWithSize.mockResolvedValue([]);
    mongoMocks.removeFDA.mockResolvedValue(undefined);
    mongoMocks.claimFDAForDeletion.mockResolvedValue({ status: 'completed' });
  });

  test('drops parquet, removes FDA and cancels agenda job', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjectsWithSize.mockResolvedValue([
      { key: 'servicepath/fdaA.parquet', size: 1024 },
    ]);
    const requestLogger = {
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      debug: jest.fn(),
    };

    await runWithLogger(requestLogger, () =>
      deleteFDA('svc', 'fdaA', 'private', '/servicepath'),
    );

    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
      'servicepath/fdaA.parquet',
    ]);
    expect(requestLogger.info).toHaveBeenCalledWith(
      {
        service: 'svc',
        fdaId: 'fdaA',
        deletedFiles: 1,
        deletedBytes: 1024,
      },
      'FDA storage objects deleted',
    );
    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
    );
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'consistency-refresh-fda-recurring', // AÑADIDO
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'clean-partition-recurring',
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledTimes(3); // Cambiado de 2 a 3
  });

  test('deleteFDA uses normalized bucket name for object storage deletion', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjectsWithSize.mockResolvedValue([
      { key: 'servicepath/fdaA.parquet', size: 0 },
    ]);

    await deleteFDA('service_name', 'fdaA', 'private', '/servicepath');

    expect(awsMocks.listObjectsWithSize).toHaveBeenCalledWith(
      {},
      'service-name',
      'servicepath/fdaA',
    );
    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'service-name', [
      'servicepath/fdaA.parquet',
    ]);
  });

  test('deleteFDA only removes objects belonging to the target FDA, not sibling FDAs sharing a prefix', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/test',
    });
    // listObjectsWithSize returns objects for both fda_test and fda_test_1 because S3
    // prefix listing matches any key starting with "test/fda_test"
    awsMocks.listObjectsWithSize.mockResolvedValue([
      { key: 'test/fda_test.parquet', size: 100 },
      { key: 'test/fda_test_1.parquet', size: 500 },
      { key: 'test/fda_test/year=2024/data.parquet', size: 200 },
      { key: 'test/fda_test_1/year=2024/data.parquet', size: 700 },
    ]);

    await deleteFDA('svc', 'fda_test', 'private', '/test');

    // Only objects belonging to fda_test must be dropped
    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
      'test/fda_test.parquet',
      'test/fda_test/year=2024/data.parquet',
    ]);
  });

  test('deleteFDA removes the staging objects left under tmp/', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjects.mockImplementation(async (_client, _bucket, prefix) =>
      prefix.startsWith('tmp/')
        ? ['tmp/servicepath/fdaA.parquet/year=2024/data_0.parquet']
        : ['servicepath/fdaA.parquet/year=2024/data_0.parquet'],
    );

    await deleteFDA('svc', 'fdaA', 'private', '/servicepath');

    expect(awsMocks.listObjects).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fdaA.parquet/',
    );
    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fdaA.parquet/year=2024/data_0.parquet',
    );
  });

  test('deleteFDA removes an uploaded file left under tmp/ by an upload job that never ran', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'failed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjects.mockImplementation(async (_client, _bucket, prefix) =>
      prefix === 'tmp/servicepath/fdaA.upload/'
        ? ['tmp/servicepath/fdaA.upload/file-id.csv']
        : [],
    );

    await deleteFDA('svc', 'fdaA', 'private', '/servicepath');

    expect(awsMocks.dropFile).toHaveBeenCalledWith(
      {},
      'svc',
      'tmp/servicepath/fdaA.upload/file-id.csv',
    );
  });

  test('deleteFDA removes FDA even when Minio has no matching objects', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjectsWithSize.mockResolvedValue([]);

    await deleteFDA('svc', 'fdaA', 'private', '/servicepath');

    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', []);
    expect(mongoMocks.removeFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
    );
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'consistency-refresh-fda-recurring', // AÑADIDO
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledWith({
      name: 'clean-partition-recurring',
      data: {
        service: 'svc',
        fdaId: 'fdaA',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledTimes(3); // Cambiado de 2 a 3
  });

  test('deleteFDA cancels both refresh and clean-partition scheduled jobs', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjects.mockResolvedValue([]);

    await deleteFDA('svc', 'fda1', 'private', '/servicepath');

    expect(agenda.cancel).toHaveBeenNthCalledWith(1, {
      name: 'refresh-fda-recurring',
      data: {
        service: 'svc',
        fdaId: 'fda1',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenNthCalledWith(2, {
      name: 'consistency-refresh-fda-recurring', // Cambiado de clean-partition a consistency
      data: {
        service: 'svc',
        fdaId: 'fda1',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenNthCalledWith(3, {
      name: 'clean-partition-recurring',
      data: {
        service: 'svc',
        fdaId: 'fda1',
        servicePath: '/servicepath',
      },
    });
    expect(agenda.cancel).toHaveBeenCalledTimes(3); // Cambiado de 2 a 3
  });

  test('throws FDANotFound when FDA does not exist', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(undefined);
    mongoMocks.retrieveFDAs.mockResolvedValue([]);

    await expect(
      deleteFDA('svc', 'missing', 'private', '/servicepath'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
    });

    expect(awsMocks.getS3Client).not.toHaveBeenCalled();
  });

  test('throws FDANotFound when service is missing even if FDA exists', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });

    await expect(
      deleteFDA('', 'fdaA', 'private', '/servicepath'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
    });

    expect(awsMocks.getS3Client).not.toHaveBeenCalled();
  });

  test('throws FDAProcessing and leaves FDA untouched when it cannot be claimed for deletion', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'fetching',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    mongoMocks.claimFDAForDeletion.mockResolvedValue(null);

    await expect(
      deleteFDA('svc', 'fdaA', 'private', '/servicepath'),
    ).rejects.toMatchObject({
      status: 409,
      type: 'FDAProcessing',
    });

    expect(mongoMocks.claimFDAForDeletion).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
    );
    expect(awsMocks.getS3Client).not.toHaveBeenCalled();
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
    expect(mongoMocks.removeFDA).not.toHaveBeenCalled();
    expect(agenda.cancel).not.toHaveBeenCalled();
  });

  test('claims FDA for deletion before touching object storage', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo-id',
      status: 'completed',
      visibility: 'private',
      servicePath: '/servicepath',
    });
    awsMocks.listObjects.mockResolvedValue([]);

    await deleteFDA('svc', 'fdaA', 'private', '/servicepath');

    expect(
      mongoMocks.claimFDAForDeletion.mock.invocationCallOrder[0],
    ).toBeLessThan(awsMocks.getS3Client.mock.invocationCallOrder[0]);
  });

  test('deleteDA removes access without accessibility lookup when scope is omitted', async () => {
    await deleteDA('svc', 'fdaA', 'daA');

    expect(mongoMocks.retrieveFDA).not.toHaveBeenCalled();
    expect(mongoMocks.removeDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      'daA',
      undefined,
    );
  });

  test('deleteDA validates accessibility when visibility and servicePath are provided', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      visibility: 'private',
      servicePath: '/servicepath',
    });

    await deleteDA('svc', 'fdaA', 'daA', 'private', '/servicepath');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
    );
    expect(mongoMocks.removeDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      'daA',
      '/servicepath',
    );
  });
});

describe('DA access and update helpers', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.validateDAQuery.mockResolvedValue(undefined);
    dbMocks.checkParams.mockImplementation((params) => params);
    mongoMocks.updateDA.mockResolvedValue(undefined);
  });

  test('getDA returns DA and injects daId into response', async () => {
    mongoMocks.retrieveDA.mockResolvedValue({
      description: 'demo',
      query: 'SELECT 1',
    });

    await expect(getDA('svc', 'fdaA', 'daA')).resolves.toEqual({
      id: 'daA',
      description: 'demo',
      query: 'SELECT 1',
    });
  });

  test('getDA throws DaNotFound when DA does not exist', async () => {
    mongoMocks.retrieveDA.mockResolvedValue(undefined);

    await expect(getDA('svc', 'fdaA', 'missing')).rejects.toMatchObject({
      status: 404,
      type: 'DaNotFound',
    });
  });

  test('putDA validates and updates DA', async () => {
    await putDA('svc', 'fdaA', 'daA', 'desc', 'SELECT id', [{ name: 'id' }]);

    expect(dbMocks.checkParams).toHaveBeenCalledWith([{ name: 'id' }]);
    expect(dbMocks.validateDAQuery).toHaveBeenCalledWith(
      {},
      'svc',
      'fdaA',
      'SELECT id',
      undefined,
    );
    expect(mongoMocks.updateDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      undefined,
      'daA',
      'desc',
      'SELECT id',
      [{ name: 'id' }],
      null,
    );
    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith({});
  });

  test('putDA persists normalized params returned by checkParams', async () => {
    const normalizedParams = [
      { name: 'enabled', type: 'Boolean', default: true },
    ];
    dbMocks.checkParams.mockReturnValueOnce(normalizedParams);

    await putDA('svc', 'fdaA', 'daA', 'desc', 'SELECT id', [
      { name: 'enabled', type: 'Boolean', default: '1' },
    ]);

    expect(mongoMocks.updateDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      undefined,
      'daA',
      'desc',
      'SELECT id',
      normalizedParams,
      null,
    );
  });

  test('putDA always releases DB connection when validation fails', async () => {
    dbMocks.validateDAQuery.mockRejectedValue(new Error('invalid DA query'));

    await expect(
      putDA('svc', 'fdaA', 'daA', 'desc', 'SELECT id', []),
    ).rejects.toThrow('invalid DA query');

    expect(dbMocks.releaseDBConnection).toHaveBeenCalledWith({});
  });

  test('createDA skips compatibility validation for unchecked FDA mode', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      cached: true,
      validationMode: 'unchecked',
      visibility: 'public',
      servicePath: '/servicepath',
    });
    mongoMocks.retrieveDA.mockResolvedValue(null);

    await createDA(
      'svc',
      'fdaA',
      'daA',
      'desc',
      'SELECT id',
      [{ name: 'id' }],
      'public',
      '/servicepath',
    );

    expect(dbMocks.validateDAQuery).not.toHaveBeenCalled();
    expect(mongoMocks.storeDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
      'daA',
      'desc',
      'SELECT id',
      [{ name: 'id' }],
      undefined,
    );
  });

  test('putDA skips compatibility validation for unchecked FDA mode', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      cached: true,
      validationMode: 'unchecked',
      visibility: 'public',
      servicePath: '/servicepath',
    });

    await putDA(
      'svc',
      'fdaA',
      'daA',
      'desc',
      'SELECT id',
      [{ name: 'id' }],
      'public',
      '/servicepath',
    );

    expect(dbMocks.validateDAQuery).not.toHaveBeenCalled();
    expect(mongoMocks.updateDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
      'daA',
      'desc',
      'SELECT id',
      [{ name: 'id' }],
      null,
    );
  });
});

//
describe('fetchFDA with refresh policies', () => {
  const agenda = {
    now: jest.fn(),
    create: jest.fn(),
  };

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    mongoMocks.createFDAMongo.mockResolvedValue(undefined);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.toParquet.mockResolvedValue(undefined);
    pgMocks.uploadTable.mockResolvedValue(undefined);
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    agenda.create.mockImplementation((name, data) => {
      const job = {
        name,
        data,
        unique: jest.fn().mockReturnThis(),
        repeatEvery: jest.fn().mockReturnThis(),
        priority: jest.fn().mockReturnThis(),
        save: jest.fn().mockResolvedValue(undefined),
      };

      return job;
    });
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
  });

  test('fetchFDA with interval refresh policy schedules periodic job', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '0 0 * * *' },
      },
      timeColumn: 'timeinstant',
    });

    expect(agenda.create).toHaveBeenCalledWith(
      'refresh-fda-recurring',
      expect.objectContaining({
        fdaId: 'fda1',
        service: 'svc',
        timeColumn: 'timeinstant',
        objStgConf: undefined,
      }),
    );

    const refreshJob = agenda.create.mock.results[0].value;
    expect(refreshJob.unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });
    expect(refreshJob.save).toHaveBeenCalled();
  });

  test('fetchFDA with window refresh policy schedules periodic job', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: { refreshInterval: '0 0 * * *', fetchSize: 'week' },
      },
      timeColumn: 'timeinstant',
    });

    const refreshJob = agenda.create.mock.results[0].value;
    expect(refreshJob.unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });
    expect(refreshJob.save).toHaveBeenCalled();
  });

  test('fetchFDA with compound fetchSize in window refresh policy schedules job', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: '2 weeks',
        },
      },
      timeColumn: 'timeinstant',
    });

    const refreshJob = agenda.create.mock.results[0].value;
    expect(refreshJob.unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });
    expect(refreshJob.save).toHaveBeenCalled();
  });

  test('fetchFDA with compound windowSize in window refresh policy schedules job', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: '3 months',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: {
        partition: 'day',
      },
    });

    const refreshJob = agenda.create.mock.results[0].value;
    expect(refreshJob.unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('0 0 * * *', {
      skipImmediate: true,
    });
    expect(refreshJob.save).toHaveBeenCalled();
  });

  test('fetchFDA keeps independent refresh jobs when creating multiple FDAs', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc 1',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '0 0 * * *' },
      },
      timeColumn: 'timeinstant',
    });

    await fetchFDA({
      fdaId: 'fda2',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc 2',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '0 0 * * *' },
      },
      timeColumn: 'timeinstant',
    });

    const refreshCreateCalls = agenda.create.mock.calls.filter(
      ([name]) => name === 'refresh-fda-recurring',
    );

    expect(refreshCreateCalls).toHaveLength(2);
    expect(refreshCreateCalls[0][1]).toEqual(
      expect.objectContaining({
        fdaId: 'fda1',
        service: 'svc',
      }),
    );
    expect(refreshCreateCalls[1][1]).toEqual(
      expect.objectContaining({
        fdaId: 'fda2',
        service: 'svc',
      }),
    );

    const createdJobs = agenda.create.mock.results.map(({ value }) => value);
    expect(createdJobs[0].unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(createdJobs[1].unique).toHaveBeenCalledWith({
      name: 'refresh-fda-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda2',
      'data.servicePath': '/servicepath',
    });
  });

  test('fetchFDA keeps independent clean-partition jobs when creating multiple FDAs with window policy', async () => {
    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc 1',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: { partition: 'day' },
    });

    await fetchFDA({
      fdaId: 'fda2',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc 2',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '0 0 * * *',
          fetchSize: 'day',
          windowSize: 'day',
        },
      },
      timeColumn: 'timeinstant',
      objStgConf: { partition: 'day' },
    });

    const cleanCreateCalls = agenda.create.mock.calls.filter(
      ([name]) => name === 'clean-partition-recurring',
    );

    expect(cleanCreateCalls).toHaveLength(2);

    const cleanJobs = agenda.create.mock.results
      .map(({ value }) => value)
      .filter((job) => job.name === 'clean-partition-recurring');

    expect(cleanJobs[0].unique).toHaveBeenCalledWith({
      name: 'clean-partition-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda1',
      'data.servicePath': '/servicepath',
    });
    expect(cleanJobs[1].unique).toHaveBeenCalledWith({
      name: 'clean-partition-recurring',
      'data.service': 'svc',
      'data.fdaId': 'fda2',
      'data.servicePath': '/servicepath',
    });
  });

  test('fetchFDA with different fetch size and partition', async () => {
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);

    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: {
            refreshInterval: '0 0 * * *', // Once a day
            fetchSize: 'week',
            windowSize: 'week',
          },
        },
        timeColumn: 'timeinstant',
        objStgConf: {
          partition: 'day',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message:
        'Fetch size "week" must use the partition unit "day" (e.g. "day" or "3 days").',
    });

    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('fetchFDA rejects a multiple of another unit than the partition', async () => {
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);

    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: { refreshInterval: '1 day', fetchSize: '3 weeks' },
        },
        timeColumn: 'timeinstant',
        objStgConf: { partition: 'month' },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message:
        'Fetch size "3 weeks" must use the partition unit "month" (e.g. "month" or "3 months").',
    });

    expect(agenda.create).not.toHaveBeenCalled();
  });

  test.each([
    ['3 months', 'month'],
    ['2 weeks', '1 week'],
    ['month', '3 weeks'],
    ['2 years', '1 year'],
  ])(
    'fetchFDA rejects fetchSize "%s" greater than windowSize "%s"',
    async (fetchSize, windowSize) => {
      dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
      const partition = fetchSize.split(' ').pop().replace(/s$/, '');

      await expect(
        fetchFDA({
          fdaId: 'fda1',
          query: 'SELECT 1',
          service: 'svc',
          visibility: 'public',
          servicePath: '/servicepath',
          description: 'desc',
          refreshPolicy: {
            type: 'window',
            params: { refreshInterval: '1 day', fetchSize, windowSize },
          },
          timeColumn: 'timeinstant',
          objStgConf: { partition },
        }),
      ).rejects.toMatchObject({
        status: 400,
        type: 'InvalidParam',
        message: `fetchSize "${fetchSize}" must not be greater than windowSize "${windowSize}".`,
      });

      expect(agenda.create).not.toHaveBeenCalled();
    },
  );

  test.each([
    ['3 months', '3 months'],
    ['3 months', '1 year'],
    ['3 months', '90 days'],
    ['week', '7 days'],
    ['month', '30 days'],
  ])(
    'fetchFDA accepts fetchSize "%s" not greater than windowSize "%s"',
    async (fetchSize, windowSize) => {
      dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
      const partition = fetchSize.split(' ').pop().replace(/s$/, '');

      await fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: { refreshInterval: '1 day', fetchSize, windowSize },
        },
        timeColumn: 'timeinstant',
        objStgConf: { partition },
      });

      expect(agenda.create).toHaveBeenCalledWith(
        'refresh-fda-recurring',
        expect.anything(),
      );
    },
  );

  test('fetchFDA does not store the query in the recurring job', async () => {
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);

    await fetchFDA({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: { refreshInterval: '1 day', fetchSize: '3 months' },
      },
      timeColumn: 'timeinstant',
      objStgConf: { partition: 'month' },
    });

    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;
    expect(refreshJob.data).not.toHaveProperty('query');
  });

  test('fetchFDA rejects invalid refresh policy types', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'invalid-type',
          params: { refreshInterval: '1 hour' },
        },
        timeColumn: 'timeinstant',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'Invalid refresh policy type "invalid-type".',
    });

    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('fetchFDA throws when servicePath is missing', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        description: 'desc',
        refreshPolicy: {
          type: 'none',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidServicePath',
    });
  });

  test('fetchFDA throws when refresh policy window and no timecolumn', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT id, name FROM users',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: { refreshInterval: '0 0 * * *', fetchSize: 'week' },
        },
        objStgConf: {},
        defaultDataAccessEnabled: true,
        cached: true,
        datasourceId: 'default',
        validationMode: 'strict',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
    });
  });

  test('fetchFDA rejects invalid refresh policy params', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda1',
        query: 'SELECT 1',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: {
            refreshInterval: '1 hour',
            fetchSize: 'day',
            windowSize: 'fakeWindowSize',
          },
        },
        timeColumn: 'timeinstant',
        objStgConf: {
          partition: 'day',
        },
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidParam',
      message: 'Invalid windowSize "fakeWindowSize".',
    });

    expect(agenda.create).not.toHaveBeenCalled();
  });
});

describe('fetchFDA with Mongo window refresh policies', () => {
  const agenda = {
    now: jest.fn(),
    create: jest.fn(),
  };

  beforeEach(() => {
    jest.clearAllMocks();
    mongoMocks.createFDAMongo.mockResolvedValue(undefined);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {
        uri: 'mongodb://mongo:27017',
        database: 'svc',
      },
    });
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    agenda.create.mockImplementation((name, data) => {
      const job = {
        name,
        data,
        unique: jest.fn().mockReturnThis(),
        repeatEvery: jest.fn().mockReturnThis(),
        priority: jest.fn().mockReturnThis(),
        save: jest.fn().mockResolvedValue(undefined),
      };

      return job;
    });
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
  });

  test('windows a Mongo filter query: first fetch uses windowSize, recurring fetch uses fetchSize', async () => {
    const fixedDate = new Date('2026-07-21T00:00:00.000Z');
    jest.useFakeTimers({ now: fixedDate });

    await fetchFDA({
      fdaId: 'fda_mongo_window',
      query: { collection: 'events', filter: { status: 'ok' } },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '1 day',
          fetchSize: 'day',
          windowSize: 'week',
        },
      },
      timeColumn: 'observedAt',
      objStgConf: { partition: 'day' },
      defaultDataAccessEnabled: true,
      cached: true,
      datasourceId: 'mongo-ds',
      validationMode: 'unchecked',
    });

    // First fetch (agenda.now) is bounded by windowSize (1 week back).
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({
        fdaId: 'fda_mongo_window',
        datasourceId: 'mongo-ds',
        query: {
          collection: 'events',
          filter: {
            $and: [
              { status: 'ok' },
              {
                $expr: {
                  $and: [
                    {
                      $gte: [
                        '$observedAt',
                        new Date('2026-07-14T00:00:00.000Z'),
                      ],
                    },
                    { $lt: ['$observedAt', '$$NOW'] },
                  ],
                },
              },
            ],
          },
        },
      }),
    );

    // Recurring fetch is bounded by fetchSize (1 day back) instead.
    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;
    expect(refreshJob.data).not.toHaveProperty('query');
    expect(refreshJob.repeatEvery).toHaveBeenCalledWith('1 day', {
      skipImmediate: true,
    });

    jest.useRealTimers();
  });

  test('windows a Mongo aggregation query by prepending a $match stage', async () => {
    const fixedDate = new Date('2026-07-21T00:00:00.000Z');
    jest.useFakeTimers({ now: fixedDate });

    await fetchFDA({
      fdaId: 'fda_mongo_window_agg',
      query: {
        collection: 'events',
        aggregation: [
          { $match: { site: 'lab' } },
          { $project: { observedAt: 1, site: 1 } },
        ],
      },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: { refreshInterval: '1 hour', fetchSize: 'hour' },
      },
      timeColumn: 'observedAt',
      defaultDataAccessEnabled: true,
      cached: true,
      datasourceId: 'mongo-ds',
      validationMode: 'unchecked',
    });

    // No windowSize is configured, so the immediate first fetch (agenda.now) stays
    // unrestricted ("infinite window"); only the recurring fetch is bounded, by fetchSize.
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({
        query: {
          collection: 'events',
          aggregation: [
            { $match: { site: 'lab' } },
            { $project: { observedAt: 1, site: 1 } },
          ],
        },
      }),
    );

    const refreshJob = agenda.create.mock.results.find(
      ({ value }) => value.name === 'refresh-fda-recurring',
    ).value;
    expect(refreshJob.data).not.toHaveProperty('query');

    jest.useRealTimers();
  });

  test('schedules clean-partition-recurring for a windowed Mongo FDA', async () => {
    await fetchFDA({
      fdaId: 'fda_mongo_window_clean',
      query: { collection: 'events', filter: {} },
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '1 day',
          fetchSize: 'day',
          windowSize: 'week',
        },
      },
      timeColumn: 'observedAt',
      objStgConf: { partition: 'day' },
      defaultDataAccessEnabled: true,
      cached: true,
      datasourceId: 'mongo-ds',
      validationMode: 'unchecked',
    });

    expect(agenda.create).toHaveBeenCalledWith('clean-partition-recurring', {
      fdaId: 'fda_mongo_window_clean',
      service: 'svc',
      servicePath: '/servicepath',
      windowSize: 'week',
      objStgConf: { partition: 'day' },
    });
  });

  test('rejects Mongo window FDA when timeColumn is missing from projection', async () => {
    await expect(
      fetchFDA({
        fdaId: 'fda_mongo_window_invalid',
        query: {
          collection: 'events',
          filter: { status: 'ok' },
          projection: { status: 1 },
        },
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'desc',
        refreshPolicy: {
          type: 'window',
          params: { refreshInterval: '1 hour', fetchSize: 'hour' },
        },
        timeColumn: 'observedAt',
        defaultDataAccessEnabled: true,
        cached: true,
        datasourceId: 'mongo-ds',
        validationMode: 'unchecked',
      }),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidMongoFDAContract',
    });

    expect(agenda.now).not.toHaveBeenCalled();
  });
});

describe('getFDAs', () => {
  const allFdas = [
    {
      _id: 'mongo1',
      fdaId: 'fda1',
      datasourceId: 'default',
      service: 'svc',
      visibility: 'public',
      servicePath: '/public',
      query: 'SELECT 1',
      status: 'completed',
    },
    {
      _id: 'mongo2',
      fdaId: 'fda2',
      service: 'svc',
      visibility: 'private',
      servicePath: '/private',
      query: 'SELECT 2',
      status: 'completed',
    },
  ];

  beforeEach(() => {
    jest.clearAllMocks();
    mongoMocks.retrieveFDAs.mockResolvedValue(allFdas);
  });

  test('returns all FDAs unfiltered when visibility and servicePath are both undefined', async () => {
    const result = await getFDAs('svc', undefined, '/public');

    expect(mongoMocks.retrieveFDAs).toHaveBeenCalledWith('svc');
    expect(result).toEqual([
      {
        id: 'fda1',
        datasourceId: 'default',
        query: 'SELECT 1',
        status: 'completed',
      },
    ]);
  });

  test('filters FDAs by visibility and servicePath when provided', async () => {
    const result = await getFDAs('svc', 'public', '/public');

    expect(result).toEqual([
      {
        id: 'fda1',
        datasourceId: 'default',
        query: 'SELECT 1',
        status: 'completed',
      },
    ]);
  });
});

describe('getFDA', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  test('returns stored FDA when visibility is undefined', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo1',
      fdaId: 'fdaA',
      datasourceId: 'default',
      service: 'svc',
      servicePath: '/public',
      visibility: 'private',
      query: 'SELECT 1',
      status: 'completed',
    });

    const result = await getFDA('svc', 'fdaA', undefined, '/public');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/public',
    );
    expect(result).toEqual({
      datasourceId: 'default',
      query: 'SELECT 1',
      status: 'completed',
    });
  });

  test('throws FDANotFound when visibility is undefined and FDA does not exist', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(null);

    await expect(
      getFDA('svc', 'fdaA', undefined, '/public'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
    });
    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/public',
    );
  });

  test('throws exact stored-FDA error message and does not query candidate list', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(undefined);

    await expect(
      getFDA('svc', 'fdaX', undefined, '/public'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
      message: 'FDA fdaX not found in service svc',
    });

    expect(mongoMocks.retrieveFDAs).not.toHaveBeenCalled();
    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaX',
      '/public',
    );
  });

  test('returns accessible FDA when visibility is provided', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue({
      _id: 'mongo1',
      fdaId: 'fdaA',
      datasourceId: 'default',
      service: 'svc',
      servicePath: '/public',
      visibility: 'public',
      query: 'SELECT 9',
      status: 'completed',
    });

    const result = await getFDA('svc', 'fdaA', 'public', '/public');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/public',
    );
    expect(result).toEqual({
      datasourceId: 'default',
      query: 'SELECT 9',
      status: 'completed',
    });
  });
});

describe('FDA storage accounting', () => {
  test('excludes temporary objects and FDA prefix collisions', async () => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjectsWithSize.mockResolvedValueOnce([
      { key: 'public/fda1.parquet/year=2026/day=1/part1.parquet', size: 10 },
      { key: 'public/fda1.parquet/year=2026/day=1/part2.parquet', size: 20 },
      { key: 'public/fda1.parquet/year=2026/day=2/part1.parquet', size: 30 },
      { key: 'public/fda10.parquet', size: 999 },
      { key: 'public/fda1.parquet_backup/part1.parquet', size: 999 },
      {
        key: 'tmp/public/fda1.parquet/year=2026/day=1/part1.parquet',
        size: 999,
      },
      { key: 'public/fda1.csv', size: 999 },
    ]);
    await expect(measureFDAStorage('svc', 'fda1', '/public')).resolves.toEqual({
      bytes: 60,
      objects: 3,
      partitions: 2,
      measuredAt: expect.any(Date),
    });
  });

  test('remeasures storage after cleaning partitions', async () => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockResolvedValueOnce([]);
    awsMocks.dropFiles.mockResolvedValueOnce(undefined);
    awsMocks.listObjectsWithSize.mockResolvedValueOnce([]);
    await cleanPartition(
      'svc',
      'fda1',
      '1 day',
      { partition: 'day' },
      '/public',
    );
    expect(mongoMocks.updateFDAStorage).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/public',
      {
        bytes: 0,
        objects: 0,
        partitions: 0,
        measuredAt: expect.any(Date),
      },
    );
    expect(mongoMocks.updateFDALastFetch).not.toHaveBeenCalled();
  });
});

describe('cleanPartition', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockResolvedValue([
      'public/fdaA.parquet/2020-01-01.parquet',
      'public/fdaA.parquet/2099-01-01.parquet',
    ]);
    awsMocks.dropFiles.mockResolvedValue(undefined);
    dbMocks.extractDate.mockReturnValue(new Date('2020-01-01'));
  });

  test('drops only partitions older than the cutoff date', async () => {
    const oldDate = new Date('2020-01-01');
    const futureDate = new Date('2099-01-01');
    dbMocks.extractDate
      .mockReturnValueOnce(oldDate)
      .mockReturnValueOnce(futureDate);

    await cleanPartition(
      'svc',
      'fdaA',
      'month',
      { partition: true },
      '/public',
    );

    expect(awsMocks.listObjects).toHaveBeenCalledWith(
      {},
      'svc',
      'public/fdaA.parquet',
    );

    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
      'public/fdaA.parquet/2020-01-01.parquet',
    ]);
  });

  test('cleanPartition uses normalized bucket name in object storage calls', async () => {
    dbMocks.extractDate.mockReturnValue(new Date('2099-01-01'));

    await cleanPartition(
      'service_name',
      'fdaA',
      'month',
      { partition: true },
      '/public',
    );

    expect(awsMocks.listObjects).toHaveBeenCalledWith(
      {},
      'service-name',
      'public/fdaA.parquet',
    );
    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'service-name', []);
  });

  test('calls dropFiles with empty array when no partitions are older than cutoff', async () => {
    const futureDate = new Date('2099-01-01');
    dbMocks.extractDate.mockReturnValue(futureDate);

    await cleanPartition(
      'svc',
      'fdaA',
      'month',
      { partition: true },
      '/public',
    );

    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', []);
  });

  test('drops partitions older than one month when windowSize is month', async () => {
    const oldDate = new Date('2020-01-01');
    const futureDate = new Date('2099-01-01');
    dbMocks.extractDate
      .mockReturnValueOnce(oldDate)
      .mockReturnValueOnce(futureDate);

    await cleanPartition(
      'svc',
      'fdaA',
      'month',
      { partition: true },
      '/public',
    );

    expect(awsMocks.dropFiles).toHaveBeenCalledWith({}, 'svc', [
      'public/fdaA.parquet/2020-01-01.parquet',
    ]);
  });

  test('throws CleaningError when FDA is not partitioned', async () => {
    await expect(
      cleanPartition('svc', 'fdaA', 'month', {}, '/public'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'CleaningError',
    });
  });

  test('throws CleaningError when partition config is undefined', async () => {
    try {
      await cleanPartition('svc', 'fdaA', 'month', undefined, '/public');
    } catch (err) {
      expect(err).toBeInstanceOf(FDAError);
      expect(err.message).toContain('Removing a non partitioned FDA');
      expect(err.type).toContain('CleaningError');
      expect(err.status).toBe(400);
    }
  });

  test('throws CleaningError when windowSize is invalid', async () => {
    try {
      await cleanPartition(
        'svc',
        'fdaA',
        'invalid_size',
        { partition: true },
        '/public',
      );
    } catch (err) {
      expect(err).toBeInstanceOf(FDAError);
      expect(err.message).toContain('Invalid unit in window param');
      expect(err.type).toContain('InvalidParam');
      expect(err.status).toBe(400);
    }
  });

  test('throws CleaningError when objStgConf.partition is undefined', async () => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockResolvedValue([]);
    awsMocks.dropFiles.mockResolvedValue(undefined);

    await expect(
      cleanPartition(
        'svc',
        'fdaA',
        'month',
        { partition: undefined },
        '/servicepath',
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'CleaningError',
      message: 'Removing a non partitioned FDA fdaA.',
    });

    expect(awsMocks.listObjects).not.toHaveBeenCalled();
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
  });

  test('throws CleaningError when objStgConf is null', async () => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockResolvedValue([]);
    awsMocks.dropFiles.mockResolvedValue(undefined);

    await expect(
      cleanPartition('svc', 'fdaA', 'month', null, '/servicepath'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'CleaningError',
      message: 'Removing a non partitioned FDA fdaA.',
    });

    expect(awsMocks.listObjects).not.toHaveBeenCalled();
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
  });

  test('throws CleaningError when objStgConf is undefined', async () => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.listObjects.mockResolvedValue([]);
    awsMocks.dropFiles.mockResolvedValue(undefined);

    await expect(
      cleanPartition('svc', 'fdaA', 'month', undefined, '/servicepath'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'CleaningError',
      message: 'Removing a non partitioned FDA fdaA.',
    });

    expect(awsMocks.listObjects).not.toHaveBeenCalled();
    expect(awsMocks.dropFiles).not.toHaveBeenCalled();
  });
});

describe('getStoredFDA', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  test('returns FDA when exists', async () => {
    const mockFda = {
      fdaId: 'fdaA',
      query: 'SELECT 1',
      visibility: 'public',
      servicePath: '/servicepath',
    };
    mongoMocks.retrieveFDA.mockResolvedValue(mockFda);

    const result = await getStoredFDA('svc', 'fdaA', '/servicepath');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/servicepath',
    );
    expect(result).toEqual(mockFda);
  });

  test('throws FDANotFound when FDA does not exist', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(null);

    await expect(
      getStoredFDA('svc', 'missing-fda', '/servicepath'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
      message: 'FDA missing-fda not found in service svc',
    });

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'missing-fda',
      '/servicepath',
    );
  });

  test('returns FDA when found', async () => {
    const mockFDA = {
      _id: 'mongo1',
      fdaId: 'fdaA',
      datasourceId: 'default',
      service: 'svc',
      servicePath: '/public',
      query: 'SELECT 1',
      status: 'completed',
    };
    mongoMocks.retrieveFDA.mockResolvedValue(mockFDA);

    const result = await getStoredFDA('svc', 'fdaA', '/public');

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/public',
    );
    expect(result).toEqual(mockFDA);
  });

  test('throws FDANotFound when FDA does not exist (null)', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(null);

    await expect(getStoredFDA('svc', 'fdaA', '/public')).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
      message: 'FDA fdaA not found in service svc',
    });

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fdaA',
      '/public',
    );
  });

  test('throws FDANotFound when retrieveFDA returns undefined', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(undefined);

    await expect(getStoredFDA('svc', 'fdaA', '/public')).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
      message: 'FDA fdaA not found in service svc',
    });
  });
});

describe('mongo utils extra coverage', () => {
  test('validateMongoFDAContract throws when attrs contain invalid strings', async () => {
    const { validateMongoFDAContract } = await loadFdaModule();

    expect(() =>
      validateMongoFDAContract({}, 'col', ['ok', ''], 'time', true),
    ).toThrow();
  });

  test('validateMongoFDAContract throws when query is invalid', async () => {
    const { validateMongoFDAContract } = await loadFdaModule();

    expect(() =>
      validateMongoFDAContract([], 'col', ['a'], 'time', true),
    ).toThrow();
  });

  test('validateMongoFDAContract throws when timeColumn not in attrs', async () => {
    const { validateMongoFDAContract } = await loadFdaModule();

    expect(() =>
      validateMongoFDAContract({ a: 1 }, 'col', ['a'], 'missing_time', true),
    ).toThrow();
  });

  test('validateMongoFDAContract accepts a valid query regardless of cached mode', async () => {
    const { validateMongoFDAContract } = await loadFdaModule();

    expect(() =>
      validateMongoFDAContract({ collection: 'col', filter: {} }),
    ).not.toThrow();
  });
});

describe('validateMongoFDAContract functions', () => {
  test('rejects window FDA when timeColumn is an aliased projection', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          filter: {},
          projection: { date_to: '$dateObservedTo' },
        },
        'date_to',
        { type: 'window', params: { fetchSize: 'year' } },
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message:
          'Mongo window FDA timeColumn must be a raw field projected with 1 or true, not an alias or expression',
      }),
    );
  });

  test('accepts window FDA when timeColumn is a raw projected field', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: { dateObservedTo: 1 } },
        'dateObservedTo',
        { type: 'window', params: { fetchSize: 'year' } },
      ),
    ).not.toThrow();
  });

  test('accepts aliased timeColumn when refreshPolicy is not window', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          filter: {},
          projection: { date_to: '$dateObservedTo' },
        },
        'date_to',
        { type: 'interval', params: { refreshInterval: '1 hour' } },
      ),
    ).not.toThrow();
  });

  test('validateFilter throws when filter is null', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: null, projection: { a: 1 } },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA filter must be a JSON object',
      }),
    );
  });

  test('validateFilter throws when filter is an array', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: [], projection: { a: 1 } },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA filter must be a JSON object',
      }),
    );
  });

  test('validateFilter throws when filter is a string', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: 'string', projection: { a: 1 } },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA filter must be a JSON object',
      }),
    );
  });

  test('validateProjection throws when projection is null', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: null },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA projection must be an object',
      }),
    );
  });

  test('validateProjection throws when projection is an array', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: [] },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA projection must be an object',
      }),
    );
  });

  test('validateTimeColumnInProjection throws when timeColumn not in projection', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: { a: 1 } },
        'timeColumnMissing',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA timeColumn must be included in projection',
      }),
    );
  });

  test('validateTimeColumnInProjection passes when timeColumn is undefined', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: { a: 1 } },
        undefined,
        true,
      ),
    ).not.toThrow();
  });

  test('validateTimeColumnInProjection passes when projection is undefined', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', filter: {}, projection: undefined },
        'time',
        true,
      ),
    ).not.toThrow();
  });

  test('validateAggregationQuery throws when query is not an array', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', aggregation: {} },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA aggregation must be a non-empty array',
      }),
    );
  });

  test('validateAggregationQuery throws when query is an empty array', () => {
    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', aggregation: [] },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA aggregation must be a non-empty array',
      }),
    );
  });

  test('validateAggregationQuery accepts a valid aggregation pipeline', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          aggregation: [
            { $match: { status: 'ok' } },
            { $group: { _id: '$status', n: { $sum: 1 } } },
          ],
        },
        'time',
        true,
      ),
    ).not.toThrow();
  });

  test('validateAggregationQuery delegates per-stage validation to assertAllowedMongoAggregationStage', () => {
    mongoMocks.assertAllowedMongoAggregationStage.mockClear();

    validateMongoFDAContract(
      {
        collection: 'col',
        aggregation: [
          { $match: { status: 'ok' } },
          { $group: { _id: '$status', n: { $sum: 1 } } },
        ],
      },
      'time',
      true,
    );

    expect(
      mongoMocks.assertAllowedMongoAggregationStage,
    ).toHaveBeenNthCalledWith(1, { $match: { status: 'ok' } });
    expect(
      mongoMocks.assertAllowedMongoAggregationStage,
    ).toHaveBeenNthCalledWith(2, {
      $group: { _id: '$status', n: { $sum: 1 } },
    });
  });

  test('validateAggregationQuery propagates errors thrown by assertAllowedMongoAggregationStage', () => {
    mongoMocks.assertAllowedMongoAggregationStage.mockImplementationOnce(() => {
      throw new FDAError(
        400,
        'InvalidMongoFDAContract',
        'Mongo FDA aggregation stage $out is not allowed',
      );
    });

    expect(() =>
      validateMongoFDAContract(
        { collection: 'col', aggregation: [{ $out: 'target' }] },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA aggregation stage $out is not allowed',
      }),
    );
  });

  test('validateAggregationQuery validates timeColumn against final $project', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          aggregation: [
            { $match: { status: 'ok' } },
            { $project: { status: 1 } },
          ],
        },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message:
          'Mongo FDA timeColumn must be included in final aggregation $project stage',
      }),
    );
  });

  test('validateAggregationQuery accepts timeColumn in final $project', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          aggregation: [
            { $match: { status: 'ok' } },
            { $project: { status: 1, time: 1 } },
          ],
        },
        'time',
        true,
      ),
    ).not.toThrow();
  });

  test('validateAggregationQuery allows timeColumn when final stage is not $project', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          aggregation: [
            { $match: { status: 'ok' } },
            { $group: { _id: '$status' } },
          ],
        },
        'time',
        true,
      ),
    ).not.toThrow();
  });

  test('validateMongoFDAContract rejects filter and aggregation together', () => {
    expect(() =>
      validateMongoFDAContract(
        {
          collection: 'col',
          filter: { status: 'ok' },
          aggregation: [{ $match: { status: 'ok' } }],
        },
        'time',
        true,
      ),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidMongoFDAContract',
        message: 'Mongo FDA query must define either filter or aggregation',
      }),
    );
  });
});

describe('lazy and onDemand FDAs', () => {
  const agenda = {
    now: jest.fn(),
    create: jest.fn(),
    cancel: jest.fn(),
  };

  const onDemandPolicy = { type: 'onDemand', params: { maxAge: '15 minutes' } };

  function storedFDA(overrides = {}) {
    return {
      fdaId: 'fdaLazy',
      service: 'svc',
      servicePath: '/servicepath',
      visibility: 'public',
      cached: true,
      query: 'SELECT id FROM users',
      datasourceId: 'default',
      refreshPolicy: onDemandPolicy,
      status: 'idle',
      lastFetch: null,
      initFetch: null,
      das: { daA: { query: 'SELECT id' } },
      ...overrides,
    };
  }

  function queryLazyFDA() {
    return executeQuery({
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      params: { fdaId: 'fdaLazy', daId: 'daA' },
    });
  }

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    mongoMocks.createFDAMongo.mockResolvedValue(undefined);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.runPreparedStatement.mockResolvedValue([{ id: 1 }]);
    dbMocks.refreshIntervalPartitionCheck.mockReturnValue(true);
    pgMocks.uploadTable.mockResolvedValue(undefined);
    jobsMocks.getAgenda.mockReturnValue(agenda);
    agenda.now.mockResolvedValue(undefined);
    agenda.create.mockImplementation((name, data) => ({
      name,
      data,
      unique: jest.fn().mockReturnThis(),
      repeatEvery: jest.fn().mockReturnThis(),
      priority: jest.fn().mockReturnThis(),
      save: jest.fn().mockResolvedValue(undefined),
    }));
    mongoMocks.releaseOnDemandRefresh.mockResolvedValue(undefined);
  });

  async function createFDA(refreshPolicy, { lazy, cached = true } = {}) {
    return fetchFDA({
      fdaId: 'fdaLazy',
      query: 'SELECT id FROM users',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy,
      objStgConf: {},
      defaultDataAccessEnabled: false,
      cached,
      datasourceId: 'default',
      validationMode: 'strict',
      downloadOptions: {},
      lazy,
    });
  }

  test('creating a lazy FDA stores it idle and schedules no job', async () => {
    const result = await createFDA(
      { type: 'interval', params: { refreshInterval: '1 hour' } },
      { lazy: true },
    );

    expect(result).toEqual({ status: 'idle' });
    expect(mongoMocks.createFDAMongo.mock.calls[0][0].lazy).toBe(true);
    expect(agenda.now).not.toHaveBeenCalled();
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('creating an onDemand FDA is lazy without asking for it', async () => {
    const result = await createFDA(onDemandPolicy);

    expect(result).toEqual({ status: 'idle' });
    expect(mongoMocks.createFDAMongo.mock.calls[0][0].lazy).toBe(true);
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('creating a non lazy FDA keeps the immediate first fetch', async () => {
    const result = await createFDA({ type: 'none' });

    expect(result).toEqual({ status: 'pending' });
    expect(mongoMocks.createFDAMongo.mock.calls[0][0].lazy).toBe(false);
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({ fdaId: 'fdaLazy' }),
    );
  });

  test.each([
    ['maxAge is missing', { type: 'onDemand', params: {} }, {}],
    ['maxAge is invalid', { type: 'onDemand', params: { maxAge: 'soon' } }, {}],
    [
      'onDemand gets interval parameters',
      {
        type: 'onDemand',
        params: { maxAge: '15 minutes', refreshInterval: '1 hour' },
      },
      {},
    ],
    ['onDemand is not lazy', onDemandPolicy, { lazy: false }],
    ['onDemand is not cached', onDemandPolicy, { cached: false }],
    ['lazy is not cached', { type: 'none' }, { lazy: true, cached: false }],
    [
      'onDemand has a windowSize without partitioning',
      { type: 'onDemand', params: { maxAge: '1 hour', windowSize: '1 week' } },
      {},
    ],
    [
      'onDemand has an invalid windowSize',
      { type: 'onDemand', params: { maxAge: '1 hour', windowSize: 'ages' } },
      {},
    ],
  ])('rejects the FDA when %s', async (_name, refreshPolicy, options) => {
    await expect(
      createFDA(refreshPolicy, { ...options, cached: options.cached ?? true }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidParam' });
    expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
  });

  test('the first query materializes an idle FDA and waits for its data', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(idle)
      .mockResolvedValueOnce({ ...idle, status: 'fetching' })
      .mockResolvedValueOnce({
        ...idle,
        status: 'completed',
        lastFetch: new Date(),
      });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(idle);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    expect(mongoMocks.claimOnDemandRefresh).toHaveBeenCalledWith(
      expect.objectContaining({
        service: 'svc',
        fdaId: 'fdaLazy',
        servicePath: '/servicepath',
        staleBefore: expect.any(Date),
        retryBefore: expect.any(Date),
      }),
    );
    expect(agenda.now).toHaveBeenCalledTimes(1);
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({
        fdaId: 'fdaLazy',
        query: 'SELECT id FROM users',
        refreshPolicy: onDemandPolicy,
      }),
    );
    expect(agenda.create).not.toHaveBeenCalled();
    expect(dbMocks.runPreparedStatement).toHaveBeenCalled();
  });

  test('a query that loses the claim waits for the running materialization', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(idle)
      .mockResolvedValueOnce({ ...idle, status: 'pending' })
      .mockResolvedValueOnce({
        ...idle,
        status: 'completed',
        lastFetch: new Date(),
      });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('a fresh onDemand FDA is queried without refreshing', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(
      storedFDA({ status: 'completed', lastFetch: new Date() }),
    );

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);
    expect(mongoMocks.claimOnDemandRefresh).not.toHaveBeenCalled();
  });

  test('an expired onDemand FDA is refreshed before answering', async () => {
    const expired = storedFDA({
      status: 'completed',
      lastFetch: new Date(Date.now() - 16 * 60 * 1000),
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(expired)
      .mockResolvedValueOnce({
        ...expired,
        status: 'completed',
        lastFetch: new Date(),
      });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(expired);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const [{ staleBefore }] = mongoMocks.claimOnDemandRefresh.mock.calls[0];
    expect(Date.now() - staleBefore.getTime()).toBeGreaterThanOrEqual(
      15 * 60 * 1000,
    );
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('a lazy interval FDA schedules its recurring refresh on first access', async () => {
    const lazyInterval = storedFDA({
      lazy: true,
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '1 hour' },
      },
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(lazyInterval)
      .mockResolvedValueOnce({
        ...lazyInterval,
        status: 'completed',
        lastFetch: new Date(Date.now() - 24 * 60 * 60 * 1000),
      });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(lazyInterval);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    expect(mongoMocks.claimOnDemandRefresh).toHaveBeenCalledWith(
      expect.objectContaining({ staleBefore: null }),
    );
    expect(agenda.now).toHaveBeenCalledTimes(1);
    expect(agenda.create).toHaveBeenCalledWith(
      'refresh-fda-recurring',
      expect.objectContaining({ fdaId: 'fdaLazy' }),
    );
  });

  test('returns 503 when the materialization fails', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(idle)
      .mockResolvedValueOnce({
        ...idle,
        status: 'failed',
        initFetch: new Date(),
        error: 'source down',
      })
      .mockResolvedValueOnce({
        ...idle,
        status: 'failed',
        initFetch: new Date(),
        error: 'source down',
      });
    mongoMocks.claimOnDemandRefresh
      .mockResolvedValueOnce(idle)
      .mockResolvedValueOnce(null);

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 503,
      type: 'FDAMaterializationFailed',
      message: expect.not.stringContaining('source down'),
    });
    expect(agenda.now).toHaveBeenCalledTimes(1);
    expect(dbMocks.runPreparedStatement).not.toHaveBeenCalled();
  });

  test('returns 503 at once while a failed materialization is in its retry backoff', async () => {
    const failed = storedFDA({
      status: 'failed',
      initFetch: new Date(),
      error: 'source down',
    });
    mongoMocks.retrieveFDA.mockResolvedValue(failed);
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 503,
      type: 'FDAMaterializationFailed',
    });
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('returns 409 when the materialization does not finish in time', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(idle)
      .mockResolvedValue({ ...idle, status: 'fetching' });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(idle);

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 409,
      type: 'FDAUnavailable',
    });
  });

  test('returns 404 when the FDA is deleted while waiting', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(idle)
      .mockResolvedValueOnce(null);
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(idle);

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 404,
      type: 'FDANotFound',
    });
  });

  test('restores the previous status when the job cannot be enqueued', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA.mockResolvedValueOnce(idle);
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(idle);
    agenda.now.mockRejectedValueOnce(new Error('agenda down'));

    await expect(queryLazyFDA()).rejects.toThrow('agenda down');
    expect(mongoMocks.releaseOnDemandRefresh).toHaveBeenCalledWith({
      service: 'svc',
      fdaId: 'fdaLazy',
      servicePath: '/servicepath',
      status: 'idle',
    });
  });

  test('a non lazy FDA without data keeps answering 409 at once', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(
      storedFDA({ refreshPolicy: { type: 'none' }, status: 'fetching' }),
    );

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 409,
      type: 'FDAUnavailable',
    });
    expect(mongoMocks.claimOnDemandRefresh).not.toHaveBeenCalled();
  });

  test('a manual refresh of an idle FDA materializes it ignoring the retry backoff', async () => {
    const failed = storedFDA({ status: 'failed', initFetch: new Date() });
    mongoMocks.retrieveFDA.mockResolvedValue(failed);
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(failed);

    await putFDA('svc', 'fdaLazy', undefined, '/servicepath');

    const [{ retryBefore }] = mongoMocks.claimOnDemandRefresh.mock.calls[0];
    expect(retryBefore.getTime()).toBeGreaterThanOrEqual(Date.now() - 1000);
    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('a manual refresh of an FDA already being materialized returns 409', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA({ status: 'pending' }));
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(
      putFDA('svc', 'fdaLazy', undefined, '/servicepath'),
    ).rejects.toMatchObject({ status: 409, type: 'AlreadyFetching' });
  });

  test('a PUT with a body on an idle FDA stores the values and requests its first fetch', async () => {
    const idle = storedFDA();
    mongoMocks.retrieveFDA.mockResolvedValue(idle);
    mongoMocks.updateFDAFields.mockResolvedValueOnce({
      ...idle,
      description: 'new description',
    });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce({
      ...idle,
      description: 'new description',
    });

    await expect(
      putFDA('svc', 'fdaLazy', undefined, '/servicepath', {
        description: 'new description',
      }),
    ).resolves.toEqual({ regenerated: true });

    expect(mongoMocks.updateFDAFields).toHaveBeenCalledWith(
      'svc',
      'fdaLazy',
      '/servicepath',
      { description: 'new description' },
      [],
    );
    const [{ retryBefore }] = mongoMocks.claimOnDemandRefresh.mock.calls[0];
    expect(retryBefore.getTime()).toBeGreaterThanOrEqual(Date.now() - 1000);
    expect(mongoMocks.regenerateFDA).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('a PUT with a body on an idle FDA claimed meanwhile by a query still answers 202', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA());
    mongoMocks.updateFDAFields.mockResolvedValueOnce(storedFDA());
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(
      putFDA('svc', 'fdaLazy', undefined, '/servicepath', {
        description: 'new description',
      }),
    ).resolves.toEqual({ regenerated: true });
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('a PUT switching a never fetched lazy interval FDA to onDemand cancels its recurring jobs', async () => {
    const failed = storedFDA({
      lazy: true,
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '1 hour' },
      },
      status: 'failed',
    });
    mongoMocks.retrieveFDA.mockResolvedValue(failed);
    mongoMocks.updateFDAFields.mockResolvedValueOnce({
      ...failed,
      refreshPolicy: onDemandPolicy,
    });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce({
      ...failed,
      refreshPolicy: onDemandPolicy,
    });

    await expect(
      putFDA('svc', 'fdaLazy', undefined, '/servicepath', {
        refreshPolicy: onDemandPolicy,
      }),
    ).resolves.toEqual({ regenerated: true });

    expect(agenda.cancel).toHaveBeenCalledTimes(3);
    expect(agenda.create).not.toHaveBeenCalled();
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('a PUT with a body on an idle FDA does not cancel jobs when the refresh policy is unchanged', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA());
    mongoMocks.updateFDAFields.mockResolvedValueOnce(storedFDA());
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(storedFDA());

    await putFDA('svc', 'fdaLazy', undefined, '/servicepath', {
      description: 'new description',
    });

    expect(agenda.cancel).not.toHaveBeenCalled();
  });

  test('a PUT with an invalid maxAge is an invalid body', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA());

    await expect(
      putFDA('svc', 'fdaLazy', undefined, '/servicepath', {
        refreshPolicy: { type: 'onDemand', params: { maxAge: 'soon' } },
      }),
    ).rejects.toMatchObject({ status: 400, type: 'InvalidUpdateBody' });
    expect(mongoMocks.updateFDAFields).not.toHaveBeenCalled();
  });

  test('creating a lazy window FDA schedules no job', async () => {
    const result = await fetchFDA({
      fdaId: 'fdaLazy',
      query: 'SELECT id, observed_at FROM users',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '1 day',
          fetchSize: 'day',
          windowSize: '1 week',
        },
      },
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      defaultDataAccessEnabled: false,
      cached: true,
      datasourceId: 'default',
      validationMode: 'strict',
      downloadOptions: {},
      lazy: true,
    });

    expect(result).toEqual({ status: 'idle' });
    expect(agenda.now).not.toHaveBeenCalled();
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('a lazy window FDA computes its window and schedules its jobs on first access', async () => {
    const lazyWindow = storedFDA({
      lazy: true,
      query: 'SELECT id, observed_at FROM users',
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      refreshPolicy: {
        type: 'window',
        params: {
          refreshInterval: '1 day',
          fetchSize: 'day',
          windowSize: '1 week',
        },
      },
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(lazyWindow)
      .mockResolvedValueOnce({
        ...lazyWindow,
        status: 'completed',
        lastFetch: new Date(),
      });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(lazyWindow);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const [, firstFetch] = agenda.now.mock.calls[0];
    expect(firstFetch.query).toMatch(/observed_at >= TIMESTAMP '/);
    expect(agenda.create.mock.calls.map(([name]) => name)).toEqual(
      expect.arrayContaining([
        'refresh-fda-recurring',
        'clean-partition-recurring',
      ]),
    );
  });

  test('the first fetch of an onDemand FDA with windowSize only asks for the window', async () => {
    const idle = storedFDA({
      query: 'SELECT id, observed_at FROM users',
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      refreshPolicy: {
        type: 'onDemand',
        params: { maxAge: '15 minutes', windowSize: '1 week' },
      },
    });
    mongoMocks.retrieveFDA.mockResolvedValueOnce(idle).mockResolvedValueOnce({
      ...idle,
      status: 'completed',
      lastFetch: new Date(),
    });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(idle);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    expect(agenda.now).toHaveBeenCalledTimes(1);
    const [, firstFetch] = agenda.now.mock.calls[0];
    expect(firstFetch.query).toMatch(/observed_at >= TIMESTAMP '/);
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('an expired partitioned onDemand FDA only fetches from the partition of its last fetch', async () => {
    const lastFetchStartedAt = new Date(Date.now() - 2 * 60 * 60 * 1000);
    const expired = storedFDA({
      status: 'completed',
      query: 'SELECT id, observed_at FROM users',
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      lastFetchStartedAt,
      lastFetch: new Date(lastFetchStartedAt.getTime() + 1000),
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(expired)
      .mockResolvedValueOnce({ ...expired, lastFetch: new Date() });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(expired);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const partitionStart = getPartitionStart(lastFetchStartedAt, 'day');
    expect(agenda.now).toHaveBeenCalledTimes(1);
    expect(agenda.now).toHaveBeenCalledWith(
      'refresh-fda',
      expect.objectContaining({
        query: `SELECT * FROM (SELECT id, observed_at FROM users) q WHERE observed_at >= TIMESTAMP '${partitionStart.toISOString()}' AND observed_at < NOW()`,
      }),
    );
    expect(agenda.create).not.toHaveBeenCalled();
  });

  test('an incremental onDemand refresh never asks for data older than the window and cleans it', async () => {
    const expired = storedFDA({
      status: 'completed',
      query: 'SELECT id, observed_at FROM users',
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      refreshPolicy: {
        type: 'onDemand',
        params: { maxAge: '15 minutes', windowSize: '2 days' },
      },
      lastFetchStartedAt: new Date(Date.now() - 30 * 24 * 60 * 60 * 1000),
      lastFetch: new Date(Date.now() - 30 * 24 * 60 * 60 * 1000),
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(expired)
      .mockResolvedValueOnce({ ...expired, lastFetch: new Date() });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(expired);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const [, refresh] = agenda.now.mock.calls[0];
    const start = new Date(refresh.query.match(/TIMESTAMP '([^']+)'/)[1]);
    const twoDaysAgo = new Date();
    twoDaysAgo.setUTCDate(twoDaysAgo.getUTCDate() - 2);
    twoDaysAgo.setUTCHours(0, 0, 0, 0);
    expect(start).toEqual(twoDaysAgo);
    expect(agenda.now).toHaveBeenCalledWith(
      'clean-partition',
      expect.objectContaining({ fdaId: 'fdaLazy', windowSize: '2 days' }),
    );
  });

  test('an incremental onDemand refresh of a Mongo FDA uses the Mongo window condition', async () => {
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'mongo-ds',
      type: 'mongodb',
      config: {},
    });
    const lastFetchStartedAt = new Date(Date.now() - 2 * 60 * 60 * 1000);
    const expired = storedFDA({
      status: 'completed',
      datasourceId: 'mongo-ds',
      query: {
        collection: 'events',
        filter: {},
        projection: { observedAt: 1 },
      },
      timeColumn: 'observedAt',
      objStgConf: { partition: 'month' },
      lastFetchStartedAt,
      lastFetch: lastFetchStartedAt,
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(expired)
      .mockResolvedValueOnce({ ...expired, lastFetch: new Date() });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(expired);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const [, refresh] = agenda.now.mock.calls[0];
    expect(refresh.query.filter.$and[1].$expr.$and[0]).toEqual({
      $gte: ['$observedAt', getPartitionStart(lastFetchStartedAt, 'month')],
    });
  });

  test.each([
    ['day', '2026-10-15T13:45:00Z', '2026-10-15T00:00:00.000Z'],
    ['week', '2026-10-15T13:45:00Z', '2026-10-12T00:00:00.000Z'],
    ['week', '2026-01-02T08:00:00Z', '2026-01-01T00:00:00.000Z'],
    ['month', '2026-10-15T13:45:00Z', '2026-10-01T00:00:00.000Z'],
    ['year', '2026-10-15T13:45:00Z', '2026-01-01T00:00:00.000Z'],
  ])('the %s partition of %s starts at %s', (partition, date, expected) => {
    expect(getPartitionStart(new Date(date), partition).toISOString()).toBe(
      expected,
    );
  });

  test('getPartitionStart rejects an unknown partition type', () => {
    expect(() => getPartitionStart(new Date(), 'decade')).toThrow(
      expect.objectContaining({ status: 400, type: 'PartitionError' }),
    );
  });

  test.each([
    [
      'onDemand has no params',
      { type: 'onDemand' },
      'observed_at',
      { partition: 'day' },
      'Missing required refresh policy parameter: maxAge.',
    ],
    [
      'a partitioned onDemand FDA has no timeColumn',
      onDemandPolicy,
      undefined,
      { partition: 'day' },
      'timeColumn is required when using partitioning.',
    ],
    [
      'a partitioned onDemand FDA has an invalid partition type',
      onDemandPolicy,
      'observed_at',
      { partition: 'decade' },
      'Invalid partition type "decade".',
    ],
    [
      'a partitioned onDemand FDA has an invalid windowSize',
      { type: 'onDemand', params: { maxAge: '1 hour', windowSize: '3 ages' } },
      'observed_at',
      { partition: 'day' },
      'Invalid windowSize "3 ages".',
    ],
  ])(
    'rejects the FDA when %s',
    async (_name, refreshPolicy, timeColumn, objStgConf, message) => {
      await expect(
        fetchFDA({
          fdaId: 'fdaLazy',
          query: 'SELECT id, observed_at FROM users',
          service: 'svc',
          visibility: 'public',
          servicePath: '/servicepath',
          description: 'desc',
          refreshPolicy,
          timeColumn,
          objStgConf,
          defaultDataAccessEnabled: false,
          cached: true,
          datasourceId: 'default',
          validationMode: 'strict',
        }),
      ).rejects.toMatchObject({ status: 400, type: 'InvalidParam', message });
      expect(mongoMocks.createFDAMongo).not.toHaveBeenCalled();
    },
  );

  test('a recent pending claim is waited for without claiming it again', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(
      storedFDA({ status: 'pending', pendingSince: new Date() }),
    );

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 409,
      type: 'FDAUnavailable',
    });
    expect(mongoMocks.claimOnDemandRefresh).not.toHaveBeenCalled();
  });

  test('a pending claim older than the pending timeout is taken over', async () => {
    const stuck = storedFDA({
      status: 'pending',
      pendingSince: new Date(Date.now() - 11 * 60 * 1000),
    });
    mongoMocks.retrieveFDA.mockResolvedValueOnce(stuck).mockResolvedValueOnce({
      ...stuck,
      status: 'completed',
      lastFetch: new Date(),
    });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(stuck);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);

    const [{ pendingBefore }] = mongoMocks.claimOnDemandRefresh.mock.calls[0];
    expect(Date.now() - pendingBefore.getTime()).toBeGreaterThanOrEqual(
      10 * 60 * 1000,
    );
    expect(agenda.now).toHaveBeenCalledTimes(1);
  });

  test('returns 409 when the FDA is being deleted while waiting for its data', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA({ status: 'deleting' }));

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 409,
      type: 'FDAUnavailable',
    });
    expect(mongoMocks.claimOnDemandRefresh).not.toHaveBeenCalled();
  });

  test('a query that loses the claim to a finished refresh answers with the new data', async () => {
    const expired = storedFDA({
      status: 'completed',
      lastFetch: new Date(Date.now() - 16 * 60 * 1000),
    });
    mongoMocks.retrieveFDA
      .mockResolvedValueOnce(expired)
      .mockResolvedValueOnce({ ...expired, lastFetch: new Date() });
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(queryLazyFDA()).resolves.toEqual([{ id: 1 }]);
    expect(agenda.now).not.toHaveBeenCalled();
  });

  test('a failed materialization does not expose the fetch error in the response', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(
      storedFDA({
        status: 'failed',
        failedAt: new Date(),
        error: 'relation "public.secret_table" does not exist',
      }),
    );
    mongoMocks.claimOnDemandRefresh.mockResolvedValueOnce(null);

    await expect(queryLazyFDA()).rejects.toMatchObject({
      status: 503,
      type: 'FDAMaterializationFailed',
      message: expect.not.stringContaining('secret_table'),
    });
  });

  test('a query to an unknown DA of a lazy FDA returns 404 without fetching', async () => {
    mongoMocks.retrieveFDA.mockResolvedValue(storedFDA());

    await expect(
      executeQuery({
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        params: { fdaId: 'fdaLazy', daId: 'missingDA' },
      }),
    ).rejects.toMatchObject({ status: 404, type: 'DaNotFound' });
    expect(mongoMocks.claimOnDemandRefresh).not.toHaveBeenCalled();
  });

  test('a manual refresh of an onDemand FDA with windowSize rebuilds only the window', async () => {
    const windowed = storedFDA({
      status: 'completed',
      lastFetch: new Date(),
      query: 'SELECT id, observed_at FROM users',
      timeColumn: 'observed_at',
      objStgConf: { partition: 'day' },
      refreshPolicy: {
        type: 'onDemand',
        params: { maxAge: '15 minutes', windowSize: '1 week' },
      },
    });
    mongoMocks.retrieveFDA.mockResolvedValue(windowed);
    mongoMocks.regenerateFDA.mockResolvedValue(windowed);

    await putFDA('svc', 'fdaLazy', undefined, '/servicepath');

    const [, refresh] = agenda.now.mock.calls[0];
    expect(refresh.query).toMatch(/observed_at >= TIMESTAMP '/);
    expect(agenda.now).toHaveBeenCalledWith(
      'clean-partition',
      expect.objectContaining({ windowSize: '1 week' }),
    );
  });
});

describe('processFDAAsync fetch lock', () => {
  const requestLogger = {
    info: jest.fn(),
    warn: jest.fn(),
    error: jest.fn(),
    debug: jest.fn(),
  };
  const run = () =>
    runWithLogger(requestLogger, () =>
      processFDAAsync('fda1', 'SELECT 1', 'svc', '/servicepath'),
    );
  const ownerOfClaim = () => mongoMocks.claimFDAForFetch.mock.calls[0][0].owner;

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.listObjects.mockReset().mockResolvedValue([]);
    awsMocks.listObjectsWithSize.mockReset().mockResolvedValue([]);
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockReset().mockResolvedValue(undefined);
    awsMocks.moveObject.mockReset().mockResolvedValue(undefined);
    dbMocks.getDBConnection.mockResolvedValue({});
    dbMocks.releaseDBConnection.mockResolvedValue(undefined);
    dbMocks.toParquet.mockResolvedValue(undefined);
    pgMocks.uploadTable.mockReset().mockResolvedValue(undefined);
    mongoMocks.updateFDAStatus.mockResolvedValue(true);
    mongoMocks.claimFDAForFetch.mockResolvedValue(true);
    mongoMocks.renewFetchLock.mockResolvedValue(true);
    mongoMocks.releaseFetchLock.mockResolvedValue(undefined);
    mongoMocks.retrieveDatasource.mockResolvedValue({
      datasourceId: 'default',
      type: 'postgres',
      config: {},
    });
  });

  test('keeps the lock alive during the refresh and releases it when it ends', async () => {
    await run();

    const owner = ownerOfClaim();
    const lock = {
      service: 'svc',
      fdaId: 'fda1',
      servicePath: '/servicepath',
      owner,
    };
    expect(jobsMocks.keepAlive).toHaveBeenCalledWith(
      expect.any(Function),
      (10 * 60 * 1000) / 3,
      expect.any(Function),
    );
    expect(mongoMocks.renewFetchLock).toHaveBeenCalledWith(lock);
    expect(mongoMocks.updateFDAStatus).toHaveBeenLastCalledWith(
      expect.objectContaining({ status: 'completed', fetchLockOwner: owner }),
    );
    expect(mongoMocks.releaseFetchLock).toHaveBeenCalledWith(lock);
  });

  test('every refresh uses its own lock owner', async () => {
    await run();
    await run();

    const [[first], [second]] = mongoMocks.claimFDAForFetch.mock.calls;
    expect(first.owner).not.toBe(second.owner);
  });

  test('propagates FDABusy without fetching when another job holds the lock', async () => {
    mongoMocks.claimFDAForFetch.mockRejectedValueOnce(
      new FDAError(409, 'FDABusy', 'busy'),
    );

    await expect(run()).rejects.toMatchObject({ type: 'FDABusy' });

    expect(pgMocks.uploadTable).not.toHaveBeenCalled();
    expect(mongoMocks.updateFDAStatus).not.toHaveBeenCalled();
  });

  test('does nothing when the FDA no longer exists or is being deleted', async () => {
    mongoMocks.claimFDAForFetch.mockResolvedValueOnce(false);

    await expect(run()).resolves.toBeUndefined();

    expect(pgMocks.uploadTable).not.toHaveBeenCalled();
    expect(jobsMocks.keepAlive).not.toHaveBeenCalled();
  });

  test('a refresh that lost its lock does not publish, clean or change the status', async () => {
    mongoMocks.renewFetchLock.mockResolvedValueOnce(false);

    await expect(run()).rejects.toMatchObject({
      status: 409,
      type: 'FetchLockLost',
    });

    expect(awsMocks.moveObject).not.toHaveBeenCalled();
    expect(awsMocks.dropFile).not.toHaveBeenCalled();
    expect(mongoMocks.updateFDAStatus).not.toHaveBeenCalledWith(
      expect.objectContaining({ status: 'failed' }),
    );
    expect(mongoMocks.updateFDAStatus).not.toHaveBeenCalledWith(
      expect.objectContaining({ status: 'completed' }),
    );
    expect(mongoMocks.releaseFetchLock).toHaveBeenCalled();
  });

  test('a failed refresh that no longer owns the lock leaves the temporary objects alone', async () => {
    pgMocks.uploadTable.mockRejectedValueOnce(new Error('upload failed'));
    mongoMocks.updateFDAStatus.mockImplementation(({ status }) =>
      Promise.resolve(status !== 'failed'),
    );

    await expect(run()).rejects.toThrow('upload failed');

    expect(mongoMocks.updateFDAStatus).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'failed',
        fetchLockOwner: ownerOfClaim(),
      }),
    );
    expect(awsMocks.dropFile).not.toHaveBeenCalled();
  });

  test('warns when the status of a published refresh cannot be completed because the lock was lost', async () => {
    mongoMocks.updateFDAStatus.mockImplementation(({ status }) =>
      Promise.resolve(status !== 'completed'),
    );

    await run();

    expect(requestLogger.warn).toHaveBeenCalledWith(
      { fdaId: 'fda1', service: 'svc', servicePath: '/servicepath' },
      'FDA fetch lock lost after publishing; the status is left to the refresh that holds it',
    );
  });

  test('a refresh completes even if its lock cannot be released', async () => {
    mongoMocks.releaseFetchLock.mockRejectedValueOnce(new Error('mongo down'));

    await expect(run()).resolves.toBeUndefined();

    expect(requestLogger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ fdaId: 'fda1' }),
      'Could not release FDA fetch lock; it will expire',
    );
  });

  test('renewing the lock while running logs a lost or failed renewal without throwing', async () => {
    await run();
    const [renew] = jobsMocks.keepAlive.mock.calls[0];

    mongoMocks.renewFetchLock.mockResolvedValueOnce(false);
    await runWithLogger(requestLogger, renew);
    mongoMocks.renewFetchLock.mockRejectedValueOnce(new Error('mongo down'));
    await runWithLogger(requestLogger, renew);

    expect(requestLogger.warn).toHaveBeenCalledWith(
      { fdaId: 'fda1', service: 'svc', servicePath: '/servicepath' },
      'FDA fetch lock lost while refreshing',
    );
    expect(requestLogger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ fdaId: 'fda1', err: expect.any(Error) }),
      'Could not renew FDA fetch lock',
    );
  });
});

describe('processFDAAsync scheduled refreshes', () => {
  const STOP_FETCH = 'stop after building the query';
  const postgresDatasource = {
    datasourceId: 'default',
    type: 'postgres',
    config: {},
  };
  const mongoDatasource = {
    datasourceId: 'mongo-ds',
    type: 'mongodb',
    config: {},
  };

  function storedFDA(refreshPolicy, objStgConf, extra = {}) {
    return {
      fdaId: 'fda1',
      service: 'svc',
      servicePath: '/servicepath',
      query: 'SELECT 1',
      timeColumn: 'timeinstant',
      refreshPolicy,
      objStgConf,
      ...extra,
    };
  }

  async function runScheduledRefresh(
    fda,
    scheduledRefresh,
    datasource = postgresDatasource,
  ) {
    mongoMocks.claimFDAForFetch.mockResolvedValue(true);
    mongoMocks.retrieveFDA.mockResolvedValue(fda);
    mongoMocks.retrieveDatasource.mockResolvedValue(datasource);
    const isMongo = datasource.type === 'mongodb';
    const fetchMock = isMongo
      ? mongoMocks.createMongoCursorReader
      : pgMocks.uploadTable;
    fetchMock.mockRejectedValueOnce(new Error(STOP_FETCH));

    await expect(
      processFDAAsync(
        fda.fdaId,
        'SELECT stale',
        fda.service,
        fda.servicePath,
        'stale_column',
        { type: 'none' },
        {},
        'default',
        scheduledRefresh,
      ),
    ).rejects.toThrow(STOP_FETCH);

    return fetchMock.mock.calls.at(-1)[isMongo ? 1 : 3];
  }

  const windowQuery = (start) =>
    `SELECT * FROM (SELECT 1) q WHERE timeinstant >= TIMESTAMP '${start}' AND timeinstant < NOW()`;

  beforeEach(() => {
    jest.clearAllMocks();
    awsMocks.getS3Client.mockReturnValue({});
    awsMocks.dropFile.mockResolvedValue(undefined);
    mongoMocks.updateFDAStatus.mockResolvedValue(undefined);
    jest.useFakeTimers({ now: new Date('2026-11-04T10:30:00.000Z') });
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  test.each([
    ['3 months', 'month', '2026-08-01T00:00:00.000Z'],
    ['month', 'month', '2026-10-01T00:00:00.000Z'],
    ['2 weeks', 'week', '2026-10-19T00:00:00.000Z'],
    ['week', 'week', '2026-10-26T00:00:00.000Z'],
    ['2 years', 'year', '2024-01-01T00:00:00.000Z'],
    ['3 days', 'day', '2026-11-01T00:00:00.000Z'],
  ])(
    'recurring refresh with fetchSize "%s" and partition "%s" starts at %s',
    async (fetchSize, partition, expectedStart) => {
      const query = await runScheduledRefresh(
        storedFDA(
          { type: 'window', params: { refreshInterval: '1 day', fetchSize } },
          { partition },
        ),
        'recurring',
      );

      expect(query).toBe(windowQuery(expectedStart));
    },
  );

  test('recurring refresh without partition does not align its start', async () => {
    const query = await runScheduledRefresh(
      storedFDA({
        type: 'window',
        params: { refreshInterval: '1 day', fetchSize: '3 months' },
      }),
      'recurring',
    );

    expect(query).toBe(windowQuery('2026-08-04T00:00:00.000Z'));
  });

  test('recurring refresh computes its start when it runs, not when it was scheduled', async () => {
    const fda = storedFDA(
      {
        type: 'window',
        params: { refreshInterval: '1 day', fetchSize: 'day' },
      },
      { partition: 'day' },
    );

    expect(await runScheduledRefresh(fda, 'recurring')).toBe(
      windowQuery('2026-11-03T00:00:00.000Z'),
    );

    jest.setSystemTime(new Date('2026-11-14T10:30:00.000Z'));

    expect(await runScheduledRefresh(fda, 'recurring')).toBe(
      windowQuery('2026-11-13T00:00:00.000Z'),
    );
  });

  test('consistency refresh fetches the windowSize computed when it runs', async () => {
    jest.setSystemTime(new Date('2026-11-14T10:30:00.000Z'));

    const query = await runScheduledRefresh(
      storedFDA(
        {
          type: 'window',
          params: {
            refreshInterval: '1 day',
            consistencyRefreshInterval: '1 week',
            fetchSize: 'day',
            windowSize: '1 week',
          },
        },
        { partition: 'day' },
      ),
      'consistency',
    );

    expect(query).toBe(windowQuery('2026-11-07T00:00:00.000Z'));
  });

  test('consistency refresh with month partitions fetches windowSize ago, not from the start of the month', async () => {
    jest.setSystemTime(new Date('2026-11-14T10:30:00.000Z'));

    const query = await runScheduledRefresh(
      storedFDA(
        {
          type: 'window',
          params: {
            refreshInterval: '1 day',
            consistencyRefreshInterval: '1 week',
            fetchSize: 'month',
            windowSize: '3 months',
          },
        },
        { partition: 'month' },
      ),
      'consistency',
    );

    expect(query).toBe(windowQuery('2026-08-14T00:00:00.000Z'));
  });

  test('consistency refresh without windowSize fetches the whole query', async () => {
    const query = await runScheduledRefresh(
      storedFDA({
        type: 'window',
        params: {
          refreshInterval: '1 hour',
          consistencyRefreshInterval: '1 day',
          fetchSize: 'day',
        },
      }),
      'consistency',
    );

    expect(query).toBe('SELECT 1');
  });

  test('recurring refresh of an interval FDA fetches the stored query, not the job one', async () => {
    const query = await runScheduledRefresh(
      storedFDA({ type: 'interval', params: { refreshInterval: '1 hour' } }),
      'recurring',
    );

    expect(query).toBe('SELECT 1');
  });

  test('recurring refresh uses the configuration of the stored FDA', async () => {
    await runScheduledRefresh(
      storedFDA(
        {
          type: 'window',
          params: { refreshInterval: '1 day', fetchSize: 'day' },
        },
        { partition: 'day' },
        { datasourceId: 'pg-ds' },
      ),
      'recurring',
    );

    expect(mongoMocks.retrieveFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      '/servicepath',
    );
    expect(mongoMocks.retrieveDatasource).toHaveBeenCalledWith('svc', 'pg-ds');
  });

  test('recurring refresh of a Mongo filter query is bounded by fetchSize', async () => {
    jest.setSystemTime(new Date('2026-07-21T00:00:00.000Z'));

    const query = await runScheduledRefresh(
      storedFDA(
        {
          type: 'window',
          params: {
            refreshInterval: '1 day',
            fetchSize: 'day',
            windowSize: 'week',
          },
        },
        { partition: 'day' },
        {
          query: { collection: 'events', filter: { status: 'ok' } },
          timeColumn: 'observedAt',
          datasourceId: 'mongo-ds',
        },
      ),
      'recurring',
      mongoDatasource,
    );

    expect(query).toEqual({
      collection: 'events',
      filter: {
        $and: [
          { status: 'ok' },
          {
            $expr: {
              $and: [
                {
                  $gte: ['$observedAt', new Date('2026-07-20T00:00:00.000Z')],
                },
                { $lt: ['$observedAt', '$$NOW'] },
              ],
            },
          },
        ],
      },
    });
  });

  test('recurring refresh of a Mongo aggregation prepends a $match stage', async () => {
    jest.setSystemTime(new Date('2026-07-21T00:00:00.000Z'));

    const query = await runScheduledRefresh(
      storedFDA(
        {
          type: 'window',
          params: { refreshInterval: '1 hour', fetchSize: 'hour' },
        },
        undefined,
        {
          query: {
            collection: 'events',
            aggregation: [
              { $match: { site: 'lab' } },
              { $project: { observedAt: 1, site: 1 } },
            ],
          },
          timeColumn: 'observedAt',
          datasourceId: 'mongo-ds',
        },
      ),
      'recurring',
      mongoDatasource,
    );

    expect(query).toEqual({
      collection: 'events',
      aggregation: [
        {
          $match: {
            $expr: {
              $and: [
                {
                  $gte: ['$observedAt', new Date('2026-07-20T23:00:00.000Z')],
                },
                { $lt: ['$observedAt', '$$NOW'] },
              ],
            },
          },
        },
        { $match: { site: 'lab' } },
        { $project: { observedAt: 1, site: 1 } },
      ],
    });
  });
});
