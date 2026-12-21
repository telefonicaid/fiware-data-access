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
  afterEach,
  beforeEach,
  describe,
  expect,
  jest,
  test,
} from '@jest/globals';
import fs from 'node:fs';
import request from 'supertest';
import { FDAError } from '../../src/lib/fdaError.js';

const fetcherMocks = {
  startFetcher: jest.fn(),
};

const jobsMocks = {
  shutdownAgenda: jest.fn(),
  initAgenda: jest.fn(),
};

const fdaMocks = {
  getFDAs: jest.fn(),
  fetchFDA: jest.fn(),
  uploadFDA: jest.fn(),
  executeQuery: jest.fn(),
  executeQueryStream: jest.fn(),
  createDA: jest.fn(),
  getFDA: jest.fn(),
  putFDA: jest.fn(),
  deleteFDA: jest.fn(),
  getDAs: jest.fn(),
  getDA: jest.fn(),
  putDA: jest.fn(),
  deleteDA: jest.fn(),
  createDatasourceForService: jest.fn(),
  getDatasourcesForService: jest.fn(),
  getDatasourceForService: jest.fn(),
  updateDatasourceForService: jest.fn(),
  deleteDatasourceForService: jest.fn(),
};

const mongoMocks = {
  createIndex: jest.fn(),
  disconnectClient: jest.fn(),
  getOperationalCollectionsSnapshot: jest.fn(),
  aggregateFDAUsage: jest.fn(),
};

const accessTrackerMocks = {
  stopAccessTracker: jest.fn(async () => {}),
};

const awsMocks = {
  destroyS3Client: jest.fn(),
};

const pgUtilsMocks = {
  closePgPools: jest.fn(),
};

const loggerMock = {
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
  debug: jest.fn(),
};

const childLoggerMock = {
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
};

const runWithLoggerMock = jest.fn(async (logger, fn) => fn());

const initialLoggerMock = {
  fatal: jest.fn(),
};

const cdaMocks = {
  handleCdaQuery: jest.fn(),
};

const utilsMocks = {
  validateAllowedFieldsBody: jest.fn(),
  validateForbiddenFieldsQuery: jest.fn(),
  parseBooleanQueryParam: jest.fn(),
  deleteTempFile: jest.fn(),
};

const originalNodeEnv = process.env.NODE_ENV;

function resetModuleMocks() {
  fetcherMocks.startFetcher.mockReset().mockResolvedValue(undefined);

  jobsMocks.shutdownAgenda.mockReset().mockResolvedValue(undefined);
  jobsMocks.initAgenda.mockReset().mockResolvedValue(undefined);

  fdaMocks.getFDAs.mockReset().mockResolvedValue([]);
  fdaMocks.fetchFDA.mockReset().mockResolvedValue({ status: 'pending' });
  fdaMocks.uploadFDA
    .mockReset()
    .mockResolvedValue({ id: 'upload-fda-id', status: 'pending' });
  fdaMocks.executeQuery.mockReset().mockResolvedValue([{ ok: true }]);
  fdaMocks.executeQueryStream
    .mockReset()
    .mockImplementation(({ res, format }) => {
      res.status(200).send(format === 'csv' ? 'streamed-csv' : 'streamed');
    });
  fdaMocks.createDA.mockReset().mockResolvedValue(undefined);
  fdaMocks.getFDA.mockReset().mockResolvedValue({ fdaId: 'fda1' });
  fdaMocks.putFDA.mockReset().mockResolvedValue({ regenerated: true });
  fdaMocks.deleteFDA.mockReset().mockResolvedValue(undefined);
  fdaMocks.getDAs.mockReset().mockResolvedValue([]);
  fdaMocks.getDA.mockReset().mockResolvedValue({ id: 'da1' });
  fdaMocks.putDA.mockReset().mockResolvedValue(undefined);
  fdaMocks.deleteDA.mockReset().mockResolvedValue(undefined);
  fdaMocks.createDatasourceForService.mockReset().mockResolvedValue(undefined);
  fdaMocks.getDatasourcesForService.mockReset().mockResolvedValue([]);
  fdaMocks.getDatasourceForService.mockReset().mockResolvedValue({
    datasourceId: 'default',
    type: 'postgres',
    config: {},
  });
  fdaMocks.updateDatasourceForService.mockReset().mockResolvedValue(undefined);
  fdaMocks.deleteDatasourceForService.mockReset().mockResolvedValue(undefined);

  mongoMocks.createIndex.mockReset().mockResolvedValue(undefined);
  mongoMocks.disconnectClient.mockReset().mockResolvedValue(undefined);
  mongoMocks.aggregateFDAUsage.mockReset().mockResolvedValue([]);
  mongoMocks.getOperationalCollectionsSnapshot.mockReset().mockResolvedValue({
    fdasTotal: 2,
    dasTotal: 5,
    fdasByStatus: [
      { status: 'completed', count: 1 },
      { status: 'failed', count: 1 },
    ],
    fdasByServiceAndPath: [
      { service: 'svc', servicePath: '/servicepath', count: 2 },
    ],
    agenda: {
      total: 3,
      failed: 1,
      locked: 0,
      byName: [{ name: 'refresh-fda', count: 3 }],
    },
  });

  awsMocks.destroyS3Client.mockReset().mockResolvedValue(undefined);
  pgUtilsMocks.closePgPools.mockReset().mockResolvedValue(undefined);

  loggerMock.info.mockReset();
  loggerMock.warn.mockReset();
  loggerMock.error.mockReset();
  loggerMock.debug.mockReset();
  childLoggerMock.info.mockReset();
  childLoggerMock.warn.mockReset();
  childLoggerMock.error.mockReset();
  initialLoggerMock.fatal.mockReset();
  runWithLoggerMock.mockClear();

  cdaMocks.handleCdaQuery.mockReset().mockResolvedValue({ rows: [] });

  utilsMocks.validateAllowedFieldsBody.mockReset().mockReturnValue(undefined);
  utilsMocks.validateForbiddenFieldsQuery
    .mockReset()
    .mockImplementation((query, forbiddenFields) => {
      const hasForbiddenField = Object.keys(query).some((key) =>
        forbiddenFields.includes(key),
      );

      if (hasForbiddenField) {
        const err = new Error(
          'Invalid fields in request query, check your request',
        );
        err.status = 400;
        err.type = 'BadRequest';
        throw err;
      }
    });
  utilsMocks.parseBooleanQueryParam.mockImplementation(
    (value, _name, defaultValue) =>
      value === undefined ? defaultValue : value === true || value === 'true',
  );
}

async function flushAsyncWork() {
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));
}

async function loadIndexModule({
  nodeEnv = 'test',
  roles = { apiServer: true, fetcher: true },
  createIndexError,
  mongoSnapshotError,
  startFetcherError,
  initAgendaError,
  disconnectError,
  destroyS3Error,
  mockListen = false,
  fileUploadMaxSize,
} = {}) {
  jest.resetModules();
  resetModuleMocks();

  process.env.NODE_ENV = nodeEnv;

  if (createIndexError) {
    mongoMocks.createIndex.mockRejectedValueOnce(createIndexError);
  }

  if (mongoSnapshotError) {
    mongoMocks.getOperationalCollectionsSnapshot.mockRejectedValue(
      mongoSnapshotError,
    );
  }

  if (startFetcherError) {
    fetcherMocks.startFetcher.mockRejectedValueOnce(startFetcherError);
  }

  if (initAgendaError) {
    jobsMocks.initAgenda.mockRejectedValueOnce(initAgendaError);
  }

  if (disconnectError) {
    mongoMocks.disconnectClient.mockRejectedValueOnce(disconnectError);
  }

  if (destroyS3Error) {
    awsMocks.destroyS3Client.mockRejectedValueOnce(destroyS3Error);
  }

  let appListenSpy;
  if (mockListen) {
    const expressModule = await import('express');
    appListenSpy = jest
      .spyOn(expressModule.default.application, 'listen')
      .mockImplementation(function (...args) {
        const callback = args[1];
        if (typeof callback === 'function') {
          callback();
        }

        return { close: jest.fn() };
      });
  }

  const registeredSignals = new Map();
  const processOnSpy = jest
    .spyOn(process, 'on')
    .mockImplementation((signal, handler) => {
      registeredSignals.set(signal, handler);
      return process;
    });
  const processExitSpy = jest
    .spyOn(process, 'exit')
    .mockImplementation(() => undefined);

  await jest.unstable_mockModule('../../src/fetcher.js', () => ({
    startFetcher: fetcherMocks.startFetcher,
  }));

  await jest.unstable_mockModule('../../src/lib/jobs.js', () => ({
    shutdownAgenda: jobsMocks.shutdownAgenda,
    initAgenda: jobsMocks.initAgenda,
  }));

  await jest.unstable_mockModule('../../src/lib/fda.js', () => ({
    VALID_VISIBILITIES: ['public', 'private'],
    getFDAs: fdaMocks.getFDAs,
    fetchFDA: fdaMocks.fetchFDA,
    executeQuery: fdaMocks.executeQuery,
    executeQueryStream: fdaMocks.executeQueryStream,
    assertFDAAccess: jest.fn(),
    uploadFDA: fdaMocks.uploadFDA,
    createDA: fdaMocks.createDA,
    getFDA: fdaMocks.getFDA,
    putFDA: fdaMocks.putFDA,
    deleteFDA: fdaMocks.deleteFDA,
    getDAs: fdaMocks.getDAs,
    getDA: fdaMocks.getDA,
    putDA: fdaMocks.putDA,
    deleteDA: fdaMocks.deleteDA,
    createDatasourceForService: fdaMocks.createDatasourceForService,
    getDatasourcesForService: fdaMocks.getDatasourcesForService,
    getDatasourceForService: fdaMocks.getDatasourceForService,
    updateDatasourceForService: fdaMocks.updateDatasourceForService,
    deleteDatasourceForService: fdaMocks.deleteDatasourceForService,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/mongo.js', () => ({
    createIndex: mongoMocks.createIndex,
    disconnectClient: mongoMocks.disconnectClient,
    aggregateFDAUsage: mongoMocks.aggregateFDAUsage,
    getOperationalCollectionsSnapshot:
      mongoMocks.getOperationalCollectionsSnapshot,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/db.js', () => ({
    getDuckDBMemorySnapshot: jest.fn().mockResolvedValue(null),
  }));

  await jest.unstable_mockModule('../../src/lib/utils/aws.js', () => ({
    destroyS3Client: awsMocks.destroyS3Client,
  }));

  await jest.unstable_mockModule('../../src/lib/accessTracker.js', () => ({
    stopAccessTracker: accessTrackerMocks.stopAccessTracker,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/pg.js', () => ({
    closePgPools: pgUtilsMocks.closePgPools,
  }));

  await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
    config: {
      port: 0,
      logger: { resSize: 120 },
      roles,
      fileUpload:
        fileUploadMaxSize === undefined
          ? undefined
          : { maxSize: fileUploadMaxSize, tmpDir: '/tmp/fda_uploads_test' },
    },
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    initLogger: jest.fn(),
    getBasicLogger: () => loggerMock,
    createChildLogger: jest.fn(() => childLoggerMock),
    getInitialLogger: () => initialLoggerMock,
    runWithLogger: runWithLoggerMock,
    getLogLevel: jest.fn(() => 'INFO'),
    setLogLevel: jest.fn((level) => level.toUpperCase()),
  }));

  await jest.unstable_mockModule('../../src/lib/compat/cdaAdapter.js', () => ({
    handleCdaQuery: cdaMocks.handleCdaQuery,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/utils.js', () => ({
    validateAllowedFieldsBody: utilsMocks.validateAllowedFieldsBody,
    validateForbiddenFieldsQuery: utilsMocks.validateForbiddenFieldsQuery,
    parseBooleanQueryParam: utilsMocks.parseBooleanQueryParam,
    deleteTempFile: utilsMocks.deleteTempFile,
  }));

  const mod = await import('../../src/index.js');
  await flushAsyncWork();

  return {
    app: mod.app,
    registeredSignals,
    processOnSpy,
    processExitSpy,
    appListenSpy,
  };
}

describe('index routes - validation and middleware branches', () => {
  let app;

  beforeEach(async () => {
    ({ app } = await loadIndexModule({
      nodeEnv: 'test',
      roles: { apiServer: true, fetcher: true },
    }));
  });

  afterEach(() => {
    jest.restoreAllMocks();
    process.env.NODE_ENV = originalNodeEnv;
  });

  test('returns 400 for missing mandatory params across route guards', async () => {
    await request(app).get('/public/fdas').expect(400);
    await request(app).put('/public/fdas/fda1').expect(400);
    await request(app).delete('/public/fdas/fda1').expect(400);

    await request(app).get('/public/fdas/fda1/das').expect(400);
    await request(app).post('/public/fdas/fda1/das').send({}).expect(400);
    await request(app).get('/public/fdas/fda1/das/da1').expect(400);
    await request(app)
      .put('/public/fdas/fda1/das/da1')
      .set('Fiware-Service', 'svc')
      .send({ description: 'without query' })
      .expect(400);

    await request(app).delete('/public/fdas/fda1/das/da1').expect(400);

    await request(app).get('/public/fdas/fda1/das/da1/data').expect(400);
    await request(app).post('/plugin/cda/api/doQuery').send({}).expect(400);
  });

  test('returns 400 when Fiware-ServicePath is missing in GET /:visibility/fdas', async () => {
    await request(app)
      .get('/public/fdas')
      .set('Fiware-Service', 'svc')
      .expect(400);
  });

  test('returns 400 when query is missing in POST /:visibility/fdas', async () => {
    await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ id: 'fda1' })
      .expect(400);
  });

  test('forwards download restrictions when creating a public FDA without authentication', async () => {
    await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/public')
      .send({
        id: 'limited',
        query: 'SELECT 1',
        maxDownloads: 5,
        validityPeriod: '7 days',
      })
      .expect(202);
    expect(fdaMocks.fetchFDA.mock.calls[0][0].downloadOptions).toEqual({
      maxDownloads: 5,
      validityPeriod: '7 days',
      expirationDate: undefined,
    });
  });

  test.each(['FDAExpired', 'DownloadLimitReached'])(
    'public data propagates %s with no-store',
    async (type) => {
      fdaMocks.executeQuery.mockRejectedValueOnce(
        new FDAError(410, type, 'Unavailable'),
      );
      await request(app)
        .get(
          '/public/fdas/limited/das/da1/data?service=svc&servicePath=%2Fpublic&outputType=json',
        )
        .expect('Cache-Control', 'no-store')
        .expect(410)
        .expect({ error: type, description: 'Unavailable' });
    },
  );

  test('forwards validationMode in POST /:visibility/fdas', async () => {
    await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({
        id: 'fda_unchecked',
        query: 'SELECT 1',
        description: 'unchecked mode',
        validationMode: 'unchecked',
      })
      .expect(202);

    expect(fdaMocks.fetchFDA).toHaveBeenCalledWith({
      fdaId: 'fda_unchecked',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'unchecked mode',
      refreshPolicy: { type: 'none' },
      objStgConf: {},
      defaultDataAccessEnabled: true,
      cached: true,
      validationMode: 'unchecked',
      downloadOptions: {
        maxDownloads: undefined,
        expirationDate: undefined,
        validityPeriod: undefined,
      },
    });
  });

  test('forwards lazy in POST /:visibility/fdas and returns the idle status', async () => {
    fdaMocks.fetchFDA.mockResolvedValueOnce({ status: 'idle' });

    const res = await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({
        id: 'fda_lazy',
        query: 'SELECT 1',
        refreshPolicy: {
          type: 'interval',
          params: { refreshInterval: '1 hour' },
        },
        lazy: true,
      })
      .expect(202);

    expect(res.body).toEqual({ id: 'fda_lazy', status: 'idle' });
    expect(fdaMocks.fetchFDA).toHaveBeenCalledWith({
      fdaId: 'fda_lazy',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      refreshPolicy: {
        type: 'interval',
        params: { refreshInterval: '1 hour' },
      },
      objStgConf: {},
      defaultDataAccessEnabled: true,
      cached: true,
      validationMode: 'strict',
      downloadOptions: {
        maxDownloads: undefined,
        expirationDate: undefined,
        validityPeriod: undefined,
      },
      lazy: true,
    });
  });

  test('returns 400 when validationMode is invalid in POST /:visibility/fdas', async () => {
    const res = await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({
        id: 'fda_invalid_mode',
        query: 'SELECT 1',
        validationMode: 'unsupportedMode',
      });

    expect(res.status).toBe(400);
    expect(res.body).toMatchObject({
      error: 'BadRequest',
    });
    expect(fdaMocks.fetchFDA).not.toHaveBeenCalled();
  });

  test('returns 400 when Fiware-Service is missing in GET /:visibility/fdas/:fdaId', async () => {
    await request(app)
      .get('/public/fdas/fda1')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(400);
  });

  test('returns 400 when Fiware-ServicePath is missing in PUT /:visibility/fdas/:fdaId', async () => {
    await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .send({})
      .expect(400);
  });

  test('returns 400 when Fiware-Service is missing in DELETE /:visibility/fdas/:fdaId', async () => {
    await request(app)
      .delete('/public/fdas/fda1')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(400);
  });

  test('returns 400 when Fiware-ServicePath is missing in GET /:visibility/fdas/:fdaId/das', async () => {
    await request(app)
      .get('/public/fdas/fda1/das')
      .set('Fiware-Service', 'svc')
      .expect(400);
  });

  test('returns 400 when required body fields are missing in POST /:visibility/fdas/:fdaId/das', async () => {
    await request(app)
      .post('/public/fdas/fda1/das')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ id: 'da1' })
      .expect(400);
  });

  test('returns 400 when Fiware-Service is missing in GET /:visibility/fdas/:fdaId/das/:daId', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(400);
  });

  test('returns 400 when query is missing in PUT /:visibility/fdas/:fdaId/das/:daId', async () => {
    await request(app)
      .put('/public/fdas/fda1/das/da1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ description: 'desc only' })
      .expect(400);
  });

  test('returns 400 when Fiware-Service is missing in GET /:visibility/fdas/:fdaId/das/:daId/data', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'application/json')
      .expect(400);
  });

  test('returns 400 when dataAccessId is missing in POST /plugin/cda/api/doQuery', async () => {
    await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc' })
      .expect(400);
  });

  test('covers health and successful CRUD-like route flows', async () => {
    fdaMocks.getFDAs.mockResolvedValueOnce([
      { id: 'fda1', visibility: 'public', servicePath: '/servicepath' },
    ]);
    fdaMocks.getFDA.mockResolvedValueOnce({ id: 'fda1' });
    fdaMocks.getDAs.mockResolvedValueOnce([{ id: 'da1' }]);
    fdaMocks.getDA.mockResolvedValueOnce({ id: 'da1' });

    const healthRes = await request(app).get('/health').expect(200);
    expect(healthRes.body.status).toBe('UP');
    expect(healthRes.body).toEqual(
      expect.objectContaining({
        timestamp: expect.any(String),
        uptimeSeconds: expect.any(Number),
        process: expect.objectContaining({
          pid: expect.any(Number),
          nodeVersion: expect.any(String),
          memory: expect.objectContaining({
            rssBytes: expect.any(Number),
            heapTotalBytes: expect.any(Number),
            heapUsedBytes: expect.any(Number),
          }),
        }),
        roles: expect.objectContaining({
          apiServer: expect.any(Boolean),
          fetcher: expect.any(Boolean),
          syncQueries: expect.any(Boolean),
        }),
        traffic: expect.objectContaining({
          totalRequests: expect.any(Number),
          errorRequests: expect.any(Number),
          inFlightRequests: expect.any(Number),
          routesObserved: expect.any(Number),
        }),
        fiware: expect.objectContaining({
          requestsWithHeaders: expect.any(Number),
          servicesObserved: expect.any(Number),
          servicePathsObserved: expect.any(Number),
        }),
      }),
    );

    await request(app)
      .get('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(200)
      .expect([
        { id: 'fda1', visibility: 'public', servicePath: '/servicepath' },
      ]);

    await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ id: 'fda1', query: 'SELECT 1', description: 'desc' })
      .expect(202);

    await request(app)
      .get('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(200)
      .expect({ id: 'fda1' });

    await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({})
      .expect(202);

    await request(app)
      .delete('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(204);

    await request(app)
      .get('/public/fdas/fda1/das')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(200)
      .expect([{ id: 'da1' }]);

    await request(app)
      .post('/public/fdas/fda1/das')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ id: 'da1', query: 'SELECT 2', description: 'da' })
      .expect(204);

    await request(app)
      .get('/public/fdas/fda1/das/da1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(200)
      .expect({ id: 'da1' });

    await request(app)
      .put('/public/fdas/fda1/das/da1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ query: 'SELECT 3', description: 'new' })
      .expect(204);

    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .query({ limit: 10 })
      .expect(200);

    await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'json' })
      .expect(200)
      .expect({ rows: [] });

    expect(fdaMocks.fetchFDA).toHaveBeenCalledWith({
      fdaId: 'fda1',
      query: 'SELECT 1',
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      description: 'desc',
      refreshPolicy: { type: 'none' },
      objStgConf: {},
      defaultDataAccessEnabled: true,
      cached: true,
      validationMode: 'strict',
      downloadOptions: {
        maxDownloads: undefined,
        expirationDate: undefined,
        validityPeriod: undefined,
      },
    });
    expect(fdaMocks.putFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'public',
      '/servicepath',
      {},
    );
    expect(fdaMocks.deleteFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'public',
      '/servicepath',
    );
    expect(fdaMocks.createDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'da1',
      'da',
      'SELECT 2',
      undefined,
      'public',
      '/servicepath',
      undefined,
    );
    expect(fdaMocks.putDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'da1',
      'new',
      'SELECT 3',
      undefined,
      'public',
      '/servicepath',
      undefined,
    );
    expect(utilsMocks.validateAllowedFieldsBody).toHaveBeenCalled();
  });

  test('covers datasource CRUD routes', async () => {
    fdaMocks.getDatasourcesForService.mockResolvedValueOnce([
      { datasourceId: 'default', type: 'postgres', config: { host: 'db' } },
    ]);
    fdaMocks.getDatasourceForService.mockResolvedValueOnce({
      datasourceId: 'default',
      type: 'postgres',
      config: { host: 'db' },
    });

    await request(app)
      .post('/datasources')
      .set('Fiware-Service', 'svc')
      .send({
        datasourceId: 'default',
        type: 'postgres',
        config: { host: 'db' },
      })
      .expect(204);

    await request(app)
      .post('/datasources')
      .set('Fiware-Service', 'svc')
      .send({
        type: 'postgres',
        config: { host: 'db' },
      })
      .expect(204);

    expect(fdaMocks.createDatasourceForService).toHaveBeenCalledWith(
      'svc',
      'default',
      'postgres',
      { host: 'db' },
    );

    await request(app)
      .get('/datasources')
      .set('Fiware-Service', 'svc')
      .expect(200)
      .expect([
        { datasourceId: 'default', type: 'postgres', config: { host: 'db' } },
      ]);

    await request(app)
      .get('/datasources/default')
      .set('Fiware-Service', 'svc')
      .expect(200)
      .expect({
        datasourceId: 'default',
        type: 'postgres',
        config: { host: 'db' },
      });

    await request(app)
      .put('/datasources/default')
      .set('Fiware-Service', 'svc')
      .send({ config: { host: 'db2' } })
      .expect(204);

    await request(app)
      .delete('/datasources/default')
      .set('Fiware-Service', 'svc')
      .expect(204);

    expect(fdaMocks.createDatasourceForService).toHaveBeenCalledWith(
      'svc',
      'default',
      'postgres',
      { host: 'db' },
    );
    expect(fdaMocks.getDatasourcesForService).toHaveBeenCalledWith('svc');
    expect(fdaMocks.getDatasourceForService).toHaveBeenCalledWith(
      'svc',
      'default',
    );
    expect(fdaMocks.updateDatasourceForService).toHaveBeenCalledWith(
      'svc',
      'default',
      undefined,
      { host: 'db2' },
    );
    expect(fdaMocks.deleteDatasourceForService).toHaveBeenCalledWith(
      'svc',
      'default',
    );
  });

  test('validates datasource routes missing headers and required fields', async () => {
    await request(app).post('/datasources').send({}).expect(400);
    await request(app).get('/datasources').expect(400);
    await request(app).get('/datasources/default').expect(400);
    await request(app).put('/datasources/default').send({}).expect(400);
    await request(app).delete('/datasources/default').expect(400);

    expect(utilsMocks.validateAllowedFieldsBody).toHaveBeenCalledWith({}, [
      'datasourceId',
      'type',
      'config',
    ]);
  });

  test('passes the updatable body fields of PUT /fdas to putFDA', async () => {
    const refreshPolicy = {
      type: 'interval',
      params: { refreshInterval: '1 hour' },
    };

    await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({
        description: 'desc',
        timeColumn: 'observedAt',
        validationMode: 'strict',
        refreshPolicy,
        objStgConf: { compression: true },
      })
      .expect(202);

    expect(fdaMocks.putFDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'public',
      '/servicepath',
      {
        description: 'desc',
        timeColumn: 'observedAt',
        validationMode: 'strict',
        refreshPolicy,
        objStgConf: { compression: true },
      },
    );
  });

  test('PUT /fdas only allows the updatable FDA fields in the body', async () => {
    await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({})
      .expect(202);

    expect(utilsMocks.validateAllowedFieldsBody).toHaveBeenCalledWith({}, [
      'description',
      'refreshPolicy',
      'timeColumn',
      'objStgConf',
      'validationMode',
      'maxDownloads',
      'expirationDate',
      'validityPeriod',
    ]);
  });

  test('returns 200 with the current status when PUT /fdas only stores the values', async () => {
    fdaMocks.putFDA.mockResolvedValueOnce({
      regenerated: false,
      status: 'completed',
    });

    const res = await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ maxDownloads: 5 })
      .expect(200);

    expect(res.body).toEqual({ id: 'fda1', status: 'completed' });
  });

  test('returns 409 when PUT /fdas targets a fresh-only FDA', async () => {
    fdaMocks.putFDA.mockRejectedValueOnce(
      new FDAError(
        409,
        'FDAOnlyFresh',
        'FDA fda1 is configured as only-fresh and does not support this operation.',
      ),
    );

    const res = await request(app)
      .put('/public/fdas/fda1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(409);

    expect(res.body).toEqual({
      error: 'FDAOnlyFresh',
      description:
        'FDA fda1 is configured as only-fresh and does not support this operation.',
    });
  });

  test('returns prometheus metrics in text format by default', async () => {
    await request(app).get('/health').expect(200);

    const res = await request(app).get('/metrics').expect(200);
    expect(res.headers['content-type']).toContain('text/plain');
    expect(res.headers['content-type']).toContain('version=0.0.4');
    expect(res.headers['content-type']).toContain('charset=utf-8');
    expect(res.text).toContain(
      '# HELP fda_up Service liveness indicator (1=up).',
    );
    expect(res.text).toContain('# TYPE fda_http_server_requests_total counter');
    expect(res.text).toContain('fda_http_server_requests_total');
    expect(res.text).toContain('fda_tenant_requests_total');
    expect(res.text).toContain('fda_catalog_fdas_by_service');
    expect(res.text).toContain('fda_jobs_agenda_total');
    expect(res.text).toContain('# EOF');
  });

  test('returns service totals and the servicePath breakdown from persisted accounting', async () => {
    mongoMocks.aggregateFDAUsage.mockResolvedValue([
      {
        servicePath: '/a',
        fdas: 1,
        bytes: 10,
        objects: 2,
        partitions: 1,
        queries: 3,
        sinceLastFetch: 1,
        refreshDurationMs: 10,
        refreshBytesFetched: 20,
        lastAccessAt: '2026-10-01T00:00:00.000Z',
      },
      {
        servicePath: '/b',
        fdas: 2,
        bytes: 30,
        objects: 4,
        partitions: 2,
        queries: 5,
        sinceLastFetch: 2,
        refreshDurationMs: 30,
        refreshBytesFetched: 40,
        lastAccessAt: '2026-10-02T00:00:00.000Z',
      },
    ]);
    const res = await request(app)
      .get('/usage')
      .set('Fiware-Service', 'svc')
      .expect(200);
    expect(mongoMocks.aggregateFDAUsage).toHaveBeenCalledWith('svc');
    expect(res.body.service).toEqual({
      fdas: 3,
      bytes: 40,
      objects: 6,
      partitions: 3,
      queries: 8,
      sinceLastFetch: 3,
      refreshDurationMs: 40,
      refreshBytesFetched: 60,
      lastAccessAt: '2026-10-02T00:00:00.000Z',
    });
    expect(res.body.byServicePath).toHaveLength(2);
    const scoped = await request(app)
      .get('/usage')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/a')
      .expect(200);
    expect(scoped.body.service).toEqual(res.body.service);
    expect(scoped.body.servicePath).toMatchObject({
      fdas: 1,
      bytes: 10,
      queries: 3,
    });
    expect(scoped.body.byServicePath).toBeUndefined();
  });

  test('returns zero accounting for an empty service or servicePath', async () => {
    const res = await request(app)
      .get('/usage')
      .set('Fiware-Service', 'empty')
      .set('Fiware-ServicePath', '/missing')
      .expect(200);
    expect(res.body.servicePath).toEqual(res.body.service);
    expect(res.body.service).toEqual({
      fdas: 0,
      bytes: 0,
      objects: 0,
      partitions: 0,
      queries: 0,
      sinceLastFetch: 0,
      refreshDurationMs: 0,
      refreshBytesFetched: 0,
      lastAccessAt: null,
    });
  });

  test('requires a service for usage and forwards persistence failures', async () => {
    await request(app).get('/usage').expect(400);
    expect(mongoMocks.aggregateFDAUsage).not.toHaveBeenCalled();
    mongoMocks.aggregateFDAUsage.mockRejectedValueOnce(
      new FDAError(500, 'MongoDBServerError', 'offline'),
    );
    const res = await request(app)
      .get('/usage')
      .set('Fiware-Service', 'svc')
      .expect(500);
    expect(res.body.error).toBe('MongoDBServerError');
  });

  test('exposes persisted accounting metrics for paths and their service total', async () => {
    const snapshot = await mongoMocks.getOperationalCollectionsSnapshot();
    mongoMocks.getOperationalCollectionsSnapshot.mockResolvedValue({
      ...snapshot,
      fdasByServiceAndPath: [
        {
          service: 'svc',
          servicePath: '/a',
          count: 1,
          bytes: 10,
          objects: 2,
          partitions: 1,
          queries: 3,
          sinceLastFetch: 1,
          refreshDurationMs: 1500,
          refreshBytesFetched: 20,
          lastAccessAt: new Date('2026-10-01T00:00:00Z'),
        },
        {
          service: 'svc',
          servicePath: '/b',
          count: 2,
          bytes: 30,
          objects: 4,
          partitions: 2,
          queries: 5,
          sinceLastFetch: 2,
          refreshDurationMs: 2500,
          refreshBytesFetched: 40,
        },
      ],
    });
    const res = await request(app).get('/metrics').expect(200);
    expect(res.text).toContain(
      'fda_usage_storage_bytes{fiware_service="svc",fiware_service_path="/a"} 10',
    );
    expect(res.text).toContain(
      'fda_usage_storage_bytes{fiware_service="svc"} 40',
    );
    expect(res.text).toContain('fda_usage_queries{fiware_service="svc"} 8');
    expect(res.text).toContain(
      'fda_usage_queries_since_last_fetch{fiware_service="svc"} 3',
    );
    expect(res.text).toContain(
      'fda_usage_last_refresh_duration_seconds{fiware_service="svc"} 4',
    );
    expect(res.text).toContain(
      'fda_usage_last_refresh_bytes_fetched{fiware_service="svc"} 60',
    );
    expect(res.text).toContain('# TYPE fda_usage_storage_objects gauge');
    expect(res.text).toContain('# TYPE fda_usage_storage_partitions gauge');
  });

  test('serves GET and POST /logLevel', async () => {
    const getRes = await request(app).get('/logLevel').expect(200);
    expect(getRes.body).toEqual({ level: 'INFO' });

    const postRes = await request(app)
      .post('/logLevel')
      .send({ level: 'debug' })
      .expect(200);
    expect(postRes.body).toEqual({ level: 'DEBUG' });
  });

  test('serves OpenAPI/Swagger documentation at /api-docs and /api-docs.json', async () => {
    const specRes = await request(app).get('/api-docs.json').expect(200);
    expect(specRes.headers['content-type']).toContain('application/json');
    expect(specRes.body.openapi).toBe('3.0.3');
    expect(specRes.body.paths['/health']).toBeDefined();
    expect(specRes.body.paths['/logLevel'].get).toBeDefined();
    expect(specRes.body.paths['/logLevel'].post).toBeDefined();
    expect(specRes.body.paths['/admin/log'].get).toBeDefined();
    expect(specRes.body.paths['/admin/log'].put).toBeDefined();
    expect(specRes.body.paths['/{visibility}/fdas']).toBeDefined();

    await request(app).get('/api-docs').expect(301);

    const uiRes = await request(app).get('/api-docs/').expect(200);
    expect(uiRes.headers['content-type']).toContain('text/html');
    expect(uiRes.text).toContain('swagger-ui');
  });

  test('health payload includes mongo operational snapshot fields', async () => {
    const res = await request(app).get('/health').expect(200);

    expect(res.body.mongo).toEqual(
      expect.objectContaining({
        scrapeOk: true,
        source: expect.stringMatching(/live|cache/),
        fdasTotal: 2,
        dasTotal: 5,
        agendaJobsTotal: 3,
        agendaJobsFailed: 1,
        agendaJobsLocked: 0,
      }),
    );
  });

  test('metrics still respond when mongo snapshot fails and expose scrape failure metric', async () => {
    ({ app } = await loadIndexModule({
      nodeEnv: 'test',
      roles: { apiServer: true, fetcher: true },
      mongoSnapshotError: new Error('mongo offline'),
    }));

    const healthRes = await request(app).get('/health').expect(200);
    expect(healthRes.body.mongo.scrapeOk).toBe(false);
    expect(healthRes.body.mongo.source).toBe('stale');
    expect(healthRes.body.mongo.lastError).toContain('mongo offline');

    const metricsRes = await request(app).get('/metrics').expect(200);
    expect(metricsRes.text).toContain('fda_mongo_scrape_success 0');
    expect(metricsRes.text).toContain('# EOF');
  });

  test('returns openmetrics content-type when requested by Accept header', async () => {
    const res = await request(app)
      .get('/metrics')
      .set('Accept', 'application/openmetrics-text')
      .expect(200);

    expect(res.headers['content-type']).toContain(
      'application/openmetrics-text',
    );
    expect(res.headers['content-type']).toContain('version=1.0.0');
    expect(res.headers['content-type']).toContain('charset=utf-8');
    expect(res.text).toContain('# TYPE fda_up gauge');
    expect(res.text).toContain('# EOF');
  });

  test('returns 406 when Accept header does not include a supported metrics format', async () => {
    const res = await request(app)
      .get('/metrics')
      .set('Accept', 'application/json')
      .expect(406);

    expect(res.body).toEqual({
      error: 'NotAcceptable',
      description:
        'Accept header must allow application/openmetrics-text or text/plain',
    });
  });

  test('routes data endpoint through NDJSON streaming when Accept requests ndjson', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'application/x-ndjson')
      .query({ offset: 2 })
      .expect(200)
      .expect('streamed');

    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        params: expect.objectContaining({
          fdaId: 'fda1',
          daId: 'da1',
          offset: '2',
        }),
      }),
    );
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('GET /:visibility/fdas/:fdaId/data no longer exists', async () => {
    await request(app)
      .get('/public/fdas/fda1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(404);

    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('rejects outputType on data endpoint even when Accept is ndjson', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'application/x-ndjson')
      .query({
        outputType: 'csv',
        minAge: 25,
      })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Invalid fields in request query, check your request',
    });
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('supports query-style DA variant on GET /:visibility/fdas/:fdaId/das/:daId/data', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ id: 1 }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
        minAge: '18',
        outputType: 'json',
      })
      .expect(200);

    expect(res.body).toEqual([{ id: 1 }]);
    expect(fdaMocks.executeQuery).toHaveBeenCalledWith({
      service: 'svc',
      visibility: 'public',
      servicePath: '/servicepath',
      params: {
        fdaId: 'fda1',
        daId: 'da1',
        minAge: '18',
      },
    });
  });

  test('supports query-style DA outputType from query param on existing URL', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
        minAge: '18',
        outputType: 'csv',
      })
      .expect(200);

    expect(res.text).toBe('streamed-csv');
    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({
        format: 'csv',
      }),
    );
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('routes query-style outputType=sql through streaming with the SQL params split from the DA params', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
        minAge: '18',
        outputType: 'sql',
        sqlTable: 'backup',
        sqlHypertable: 'timeinstant',
        sqlFormat: 'copy',
      })
      .expect(200);

    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({
        format: 'sql',
        params: { fdaId: 'fda1', daId: 'da1', minAge: '18' },
        sqlOptions: {
          table: 'backup',
          schema: undefined,
          hypertableColumn: 'timeinstant',
          format: 'copy',
        },
      }),
    );
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('routes header-style Accept application/sql through streaming with default SQL options', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'application/sql')
      .query({ sqlSchema: 'archive' })
      .expect(200);

    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({
        format: 'sql',
        params: { fdaId: 'fda1', daId: 'da1' },
        sqlOptions: {
          table: undefined,
          schema: 'archive',
          hypertableColumn: undefined,
          format: 'insert',
        },
      }),
    );
  });

  test('rejects SQL params when the requested output is not SQL', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
        outputType: 'csv',
        sqlTable: 'backup',
      })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Query params sqlTable are only allowed with SQL output.',
    });
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('returns 400 for invalid query-style outputType in DA data URL', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
        outputType: 'html',
      })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: expect.stringContaining("Invalid outputType 'html'"),
    });
  });

  test('returns 409 when DA data URL mixes query-style context with legacy headers', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .query({
        service: 'svc',
        servicePath: '/servicepath',
      })
      .expect(409);

    expect(res.body.error).toBe('RequestStyleConflict');
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('returns 400 when query-style service context is incomplete in DA data URL', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .query({
        service: 'svc',
      })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('covers DELETE DA route success path', async () => {
    await request(app)
      .delete('/public/fdas/fda1/das/da1')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(204);

    expect(fdaMocks.deleteDA).toHaveBeenCalledWith(
      'svc',
      'fda1',
      'da1',
      'public',
      '/servicepath',
    );
  });

  test('handles CDA adapter exceptions with a 500 response', async () => {
    cdaMocks.handleCdaQuery.mockRejectedValueOnce(
      new Error('adapter exploded'),
    );

    const res = await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'json' });

    expect(res.status).toBe(500);
    expect(res.body).toEqual({
      error: 'InternalServerError',
      description: 'adapter exploded',
    });
    expect(loggerMock.error).toHaveBeenCalledWith(
      expect.objectContaining({
        path: '/public/svc',
        dataAccessId: 'da1',
        err: expect.any(Error),
      }),
      'Error executing query',
    );
  });

  test('uses typed CDA adapter errors in /plugin/cda/api/doQuery response', async () => {
    const typedErr = new Error('invalid query for tenant');
    typedErr.status = 422;
    typedErr.type = 'CDAValidationError';
    cdaMocks.handleCdaQuery.mockRejectedValueOnce(typedErr);

    const res = await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'json' })
      .expect(422);

    expect(res.body).toEqual({
      error: 'CDAValidationError',
      description: 'invalid query for tenant',
    });
  });

  test('covers middleware capture fallback for unserializable payloads', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ total: 1n }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .query({});

    expect(res.status).toBe(500);
    expect(res.body.error).toBe('InternalServerError');
  });

  test('uses error middleware 500 branch when route throws generic errors', async () => {
    fdaMocks.getFDAs.mockRejectedValueOnce(new Error('unexpected failure'));

    const res = await request(app)
      .get('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(500);

    expect(res.body).toEqual({
      error: 'InternalServerError',
      description: 'unexpected failure',
    });

    expect(childLoggerMock.error).toHaveBeenCalledWith(
      expect.objectContaining({
        message: 'unexpected failure',
        type: 'InternalServerError',
      }),
      'Server error',
    );
  });

  test('uses error middleware warning branch for handled 4xx errors', async () => {
    const err = new Error('missing fda');
    err.status = 404;
    err.type = 'NotFound';
    fdaMocks.getFDAs.mockRejectedValueOnce(err);

    const res = await request(app)
      .get('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(404);

    expect(res.body).toEqual({
      error: 'NotFound',
      description: 'missing fda',
    });
    expect(childLoggerMock.warn).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 404,
      }),
      'Client error',
    );
  });

  test('rejects outputType query param on data endpoint', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .query({ outputType: 'xml' })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Invalid fields in request query, check your request',
    });
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('returns 406 for unsupported Accept header on data endpoint', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'video/mpg4')
      .expect(406);

    expect(res.body).toEqual({
      error: 'NotAcceptable',
      description:
        'Accept header must allow application/json, application/x-ndjson, text/csv, application/vnd.openxmlformats-officedocument.spreadsheetml.sheet, application/vnd.fiware.cda+json, or application/sql',
    });
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('defaults to JSON when no Accept header is sent', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ col: 1 }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(200);

    expect(res.body).toEqual([{ col: 1 }]);
    expect(fdaMocks.executeQuery).toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('defaults to JSON when Accept is */*', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ col: 2 }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', '*/*')
      .expect(200);

    expect(res.body).toEqual([{ col: 2 }]);
    expect(fdaMocks.executeQuery).toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).not.toHaveBeenCalled();
  });

  test('routes to CSV streaming when Accept is text/*', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'text/*')
      .expect(200);

    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({ format: 'csv' }),
    );
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('uses q-value priority: skips unsupported type and picks ndjson over json', async () => {
    await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'text/html;q=1.0, application/x-ndjson;q=0.8, */*;q=0.1')
      .expect(200);

    expect(fdaMocks.executeQueryStream).toHaveBeenCalled();
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.not.objectContaining({ format: 'csv' }),
    );
  });

  test('routes to xls when Accept is application/vnd.ms-excel', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ col: 'v' }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'application/vnd.ms-excel')
      .expect(200);

    expect(res.headers['content-type']).toMatch(
      /application\/vnd\.openxmlformats-officedocument\.spreadsheetml\.sheet/,
    );
    expect(fdaMocks.executeQuery).toHaveBeenCalled();
  });

  test('routes data endpoint through CSV streaming when Accept requests csv', async () => {
    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set('Accept', 'text/csv')
      .expect(200);

    expect(res.text).toBe('streamed-csv');
    expect(fdaMocks.executeQueryStream).toHaveBeenCalledWith(
      expect.objectContaining({
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        format: 'csv',
      }),
    );
    expect(fdaMocks.executeQuery).not.toHaveBeenCalled();
  });

  test('returns Excel buffer when Accept requests xlsx on data endpoint', async () => {
    fdaMocks.executeQuery.mockResolvedValueOnce([{ col1: 'v1', col2: 42 }]);

    const res = await request(app)
      .get('/public/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .set(
        'Accept',
        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
      )
      .expect(200);

    expect(res.headers['content-type']).toMatch(
      /application\/vnd\.openxmlformats-officedocument\.spreadsheetml\.sheet/,
    );
    expect(res.headers['content-disposition']).toMatch(/results\.xlsx/);
    expect(res.body).toBeTruthy();
  });

  test('returns 400 for invalid visibility on data endpoint', async () => {
    const invalidVisibilityError = new Error(
      'Visibility must be public or private',
    );
    invalidVisibilityError.status = 400;
    invalidVisibilityError.type = 'InvalidVisibility';
    fdaMocks.executeQuery.mockRejectedValueOnce(invalidVisibilityError);

    const res = await request(app)
      .get('/shared/fdas/fda1/das/da1/data')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .expect(400);

    expect(res.body).toEqual({
      error: 'InvalidVisibility',
      description: 'Visibility must be public or private',
    });
  });

  test('returns 400 for invalid Fiware-ServicePath when creating FDAs', async () => {
    const invalidServicePathError = new Error(
      'Fiware-ServicePath must be a non-root absolute path (e.g. /servicepath)',
    );
    invalidServicePathError.status = 400;
    invalidServicePathError.type = 'InvalidServicePath';
    fdaMocks.fetchFDA.mockRejectedValueOnce(invalidServicePathError);

    const res = await request(app)
      .post('/public/fdas')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', 'shared')
      .send({ id: 'fda1', query: 'SELECT 1' })
      .expect(400);

    expect(res.body).toEqual({
      error: 'InvalidServicePath',
      description:
        'Fiware-ServicePath must be a non-root absolute path (e.g. /servicepath)',
    });
  });

  test('returns 400 for invalid outputType on POST /doQuery', async () => {
    const res = await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'html' })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: expect.stringContaining("Invalid outputType 'html'"),
    });
    expect(cdaMocks.handleCdaQuery).not.toHaveBeenCalled();
  });

  test('returns CSV when outputType=csv is requested on POST /doQuery', async () => {
    cdaMocks.handleCdaQuery.mockResolvedValueOnce([{ col1: 'x', col2: 'y' }]);

    const res = await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'csv' })
      .expect(200);

    expect(res.headers['content-type']).toMatch(/text\/csv/);
    expect(res.text).toContain('col1,col2');
    expect(cdaMocks.handleCdaQuery).toHaveBeenCalledWith(
      expect.objectContaining({
        outputType: 'csv',
      }),
    );
  });

  test('returns Excel buffer when outputType=xls is requested on POST /doQuery', async () => {
    cdaMocks.handleCdaQuery.mockResolvedValueOnce([{ col1: 'v1' }]);

    const res = await request(app)
      .post('/plugin/cda/api/doQuery')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .send({ path: '/public/svc', dataAccessId: 'da1', outputType: 'xls' })
      .expect(200);

    expect(res.headers['content-type']).toMatch(
      /application\/vnd\.openxmlformats-officedocument\.spreadsheetml\.sheet/,
    );
    expect(res.headers['content-disposition']).toMatch(/results\.xlsx/);
  });

  test('returns 400 for invalid outputType on GET /doQuery', async () => {
    const res = await request(app)
      .get('/plugin/cda/api/doQuery')
      .query({
        path: '/public/svc',
        dataAccessId: 'da1',
        outputType: 'html',
      })
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: expect.stringContaining("Invalid outputType 'html'"),
    });
    expect(cdaMocks.handleCdaQuery).not.toHaveBeenCalled();
  });

  test('returns CSV when outputType=csv is requested on GET /plugin/cda/api/doQuery with legacy path', async () => {
    cdaMocks.handleCdaQuery.mockResolvedValueOnce([{ col1: 'x', col2: 'y' }]);

    const res = await request(app)
      .get('/plugin/cda/api/doQuery')
      .query({
        path: '/home/sc_alcoi/verticals/public/environment.cda',
        dataAccessId: 'airqualityobserved',
        _TRUST_USER_: 'opendata_sc_alcoi',
        outputType: 'csv',
      })
      .expect(200);

    expect(res.headers['content-type']).toMatch(/text\/csv/);
    expect(res.text).toContain('col1,col2');
    expect(cdaMocks.handleCdaQuery).toHaveBeenCalledWith(
      expect.objectContaining({
        body: expect.objectContaining({
          path: '/home/sc_alcoi/verticals/public/environment.cda',
          dataAccessId: 'airqualityobserved',
        }),
        outputType: 'csv',
      }),
    );
  });

  test('returns JSON payload on GET /plugin/cda/api/doQuery when outputType is omitted', async () => {
    cdaMocks.handleCdaQuery.mockResolvedValueOnce({
      metadata: [{ colIndex: 0, colName: 'col1' }],
      resultset: [['x']],
      queryInfo: { pageStart: 0, pageSize: 0, totalRows: 1 },
    });

    const res = await request(app)
      .get('/plugin/cda/api/doQuery')
      .query({
        path: '/public/svc/verticals/sql/fda1',
        dataAccessId: 'da1',
      })
      .expect(200);

    expect(res.body).toEqual({
      metadata: [{ colIndex: 0, colName: 'col1' }],
      resultset: [['x']],
      queryInfo: { pageStart: 0, pageSize: 0, totalRows: 1 },
    });
    expect(cdaMocks.handleCdaQuery).toHaveBeenCalledWith(
      expect.objectContaining({
        body: expect.objectContaining({
          path: '/public/svc/verticals/sql/fda1',
          dataAccessId: 'da1',
        }),
        outputType: 'json',
      }),
    );
  });
});

describe('index upload route', () => {
  let app;

  beforeEach(async () => {
    ({ app } = await loadIndexModule({
      nodeEnv: 'test',
      roles: { apiServer: true, fetcher: false },
    }));
  });

  test('POST /:visibility/fdas/upload forwards fields to uploadFDA and returns pending response', async () => {
    fdaMocks.uploadFDA.mockResolvedValueOnce({
      id: 'csv_upload_demo',
      status: 'pending',
    });

    const res = await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .field('description', 'CSV upload test')
      .field('timeColumn', 'event_date')
      .field('objStgConf', '{"partition":"day"}')
      .field('defaultDataAccess', 'false')
      .field('maxDownloads', '5')
      .field('validityPeriod', '7 days')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(202);

    expect(res.body).toEqual({ id: 'csv_upload_demo', status: 'pending' });
    expect(fdaMocks.uploadFDA).toHaveBeenCalledWith(
      expect.objectContaining({
        fdaId: 'csv_upload_demo',
        service: 'svc',
        visibility: 'public',
        servicePath: '/servicepath',
        description: 'CSV upload test',
        timeColumn: 'event_date',
        objStgConf: { partition: 'day' },
        defaultDataAccessEnabled: false,
        originalname: 'data.csv',
        maxDownloads: 5,
        validityPeriod: '7 days',
      }),
    );

    const [uploadFDAArgs] = fdaMocks.uploadFDA.mock.calls;
    expect(uploadFDAArgs).not.toHaveProperty('datasourceId');

    const [{ tempFilePath }] = fdaMocks.uploadFDA.mock.calls[0];
    expect(utilsMocks.deleteTempFile).toHaveBeenCalledWith(
      expect.objectContaining({ path: tempFilePath }),
    );
    fs.rmSync(tempFilePath, { force: true });
  });

  test.each([
    {
      maxDownloads: '',
      expirationDate: '',
      validityPeriod: '',
      expected: {},
    },
    {
      maxDownloads: '5',
      expirationDate: '',
      validityPeriod: '7 days',
      expected: { maxDownloads: 5, validityPeriod: '7 days' },
    },
    {
      maxDownloads: '',
      expirationDate: '2099-01-01T00:00:00Z',
      validityPeriod: '',
      expected: { expirationDate: '2099-01-01T00:00:00Z' },
    },
  ])(
    'upload ignores empty download fields: $expected',
    async ({ maxDownloads, expirationDate, validityPeriod, expected }) => {
      await request(app)
        .post('/public/fdas/upload')
        .set('Fiware-Service', 'svc')
        .set('Fiware-ServicePath', '/servicepath')
        .field('id', 'csv_upload_demo')
        .field('maxDownloads', maxDownloads)
        .field('expirationDate', expirationDate)
        .field('validityPeriod', validityPeriod)
        .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
        .expect(202);

      expect(fdaMocks.uploadFDA).toHaveBeenCalledWith(
        expect.objectContaining({
          maxDownloads: undefined,
          expirationDate: undefined,
          validityPeriod: undefined,
          ...expected,
        }),
      );

      const [{ tempFilePath }] = fdaMocks.uploadFDA.mock.calls[0];
      if (tempFilePath && fs.existsSync(tempFilePath)) {
        fs.unlinkSync(tempFilePath);
      }
    },
  );

  test('POST /:visibility/fdas/upload returns 400 when Fiware headers are missing', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .field('id', 'csv_upload_demo')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400)
      .expect({
        error: 'BadRequest',
        description: 'Missing Fiware-Service and Fiware-ServicePath headers',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('POST /:visibility/fdas/upload returns 400 when id is missing', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400)
      .expect({
        error: 'BadRequest',
        description: 'Missing "id" field in the form',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('POST /:visibility/fdas/upload returns 400 when file is missing', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .expect(400)
      .expect({
        error: 'BadRequest',
        description: 'Missing file (form field "file")',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('POST /:visibility/fdas/upload returns 400 for invalid objStgConf JSON', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .field('objStgConf', '{invalid json')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400)
      .expect({
        error: 'BadRequest',
        description: 'objStgConf must be a valid JSON object',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('POST /:visibility/fdas/upload returns 415 for unsupported file types', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'upload_bad_type')
      .attach('file', Buffer.from('hello'), 'invalid.txt')
      .expect(415)
      .expect({
        error: 'UnsupportedMediaType',
        description: 'Only CSV, XLS, or XLSX files are allowed',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('POST /:visibility/fdas/upload removes the local file after uploadFDA has stored it', async () => {
    const deleteCallsBefore = utilsMocks.deleteTempFile.mock.calls.length;
    let deleteCallsDuringUpload;
    fdaMocks.uploadFDA.mockImplementationOnce(async () => {
      deleteCallsDuringUpload = utilsMocks.deleteTempFile.mock.calls.length;
      return { id: 'csv_upload_demo', status: 'pending' };
    });

    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(202);

    const [{ tempFilePath }] = fdaMocks.uploadFDA.mock.calls[0];
    expect(deleteCallsDuringUpload).toBe(deleteCallsBefore);
    expect(utilsMocks.deleteTempFile.mock.calls.length).toBe(
      deleteCallsBefore + 1,
    );
    expect(utilsMocks.deleteTempFile).toHaveBeenLastCalledWith(
      expect.objectContaining({ path: tempFilePath }),
    );
    fs.rmSync(tempFilePath, { force: true });
  });

  test('POST /:visibility/fdas/upload returns 507 and removes the local file when the bucket quota is exceeded', async () => {
    fdaMocks.uploadFDA.mockRejectedValueOnce(
      new FDAError(507, 'StorageQuotaExceeded', 'Storage quota exceeded'),
    );

    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(507)
      .expect({
        error: 'StorageQuotaExceeded',
        description: 'Storage quota exceeded',
      });

    const [{ tempFilePath }] = fdaMocks.uploadFDA.mock.calls[0];
    expect(utilsMocks.deleteTempFile).toHaveBeenCalledWith(
      expect.objectContaining({ path: tempFilePath }),
    );
    fs.rmSync(tempFilePath, { force: true });
  });

  test('POST /:visibility/fdas/upload returns propagated FDAError from uploadFDA', async () => {
    fdaMocks.uploadFDA.mockRejectedValueOnce(
      new FDAError(409, 'DuplicatedKey', 'FDA already exists'),
    );

    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(409)
      .expect({
        error: 'DuplicatedKey',
        description: 'FDA already exists',
      });
  });

  test('POST /:visibility/fdas/upload returns 400 for invalid FDA id', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'invalid_id!@#')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400)
      .expect({
        error: 'BadRequest',
        description:
          'FDA id must contain only alphanumeric characters, hyphens, and underscores.',
      });

    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });
});

describe('index upload route - direct validation coverage', () => {
  let app;

  beforeEach(async () => {
    ({ app } = await loadIndexModule({
      nodeEnv: 'test',
      roles: { apiServer: true, fetcher: false },
    }));
  });

  test('validateUploadRequest returns 400 when id is missing (even with file)', async () => {
    // Enviamos archivo pero omitimos el campo "id"
    const res = await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Missing "id" field in the form',
    });
    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('validateUploadRequest returns 400 when file is missing (even with id)', async () => {
    const res = await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Missing file (form field "file")',
    });
    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });

  test('validateUploadRequest returns 400 and removes the temp file when defaultDataAccess is invalid', async () => {
    utilsMocks.parseBooleanQueryParam.mockImplementationOnce(() => {
      const err = new Error(
        'Query param "defaultDataAccess" must be a boolean.',
      );
      err.status = 400;
      err.type = 'BadRequest';
      throw err;
    });

    const res = await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'csv_upload_demo')
      .field('defaultDataAccess', 'maybe')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(400);

    expect(res.body).toEqual({
      error: 'BadRequest',
      description: 'Query param "defaultDataAccess" must be a boolean.',
    });
    expect(utilsMocks.deleteTempFile).toHaveBeenCalledWith(
      expect.objectContaining({ originalname: 'data.csv' }),
    );
    expect(fdaMocks.uploadFDA).not.toHaveBeenCalled();
  });
});

describe('index upload route file size limit', () => {
  let app;

  beforeEach(async () => {
    ({ app } = await loadIndexModule({
      nodeEnv: 'test',
      roles: { apiServer: true, fetcher: false },
      fileUploadMaxSize: 1,
    }));
  });

  test('POST /:visibility/fdas/upload returns 413 when file exceeds configured limit', async () => {
    await request(app)
      .post('/public/fdas/upload')
      .set('Fiware-Service', 'svc')
      .set('Fiware-ServicePath', '/servicepath')
      .field('id', 'upload_too_large')
      .attach('file', Buffer.from('id,value\n1,10\n'), 'data.csv')
      .expect(413)
      .expect({
        error: 'PayloadTooLarge',
        description: 'The file exceeds the maximum allowed size.',
      });
  });
});

describe('index bootstrap and shutdown branches', () => {
  afterEach(() => {
    jest.restoreAllMocks();
    process.env.NODE_ENV = originalNodeEnv;
  });

  test('logs startup failure and exits when no role is enabled', async () => {
    const { processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: false, fetcher: false },
    });

    expect(loggerMock.error).toHaveBeenCalledWith(
      expect.stringContaining('Startup failed: Error: At least one FDA role'),
    );
    expect(processExitSpy).toHaveBeenCalledWith(1);
  });

  test('logs startup failure and exits when createIndex rejects', async () => {
    const { processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: true, fetcher: false },
      createIndexError: new Error('mongo down'),
    });

    expect(loggerMock.error).toHaveBeenCalledWith(
      expect.stringContaining('Startup failed: Error: mongo down'),
    );
    expect(processExitSpy).toHaveBeenCalledWith(1);
  });

  test('handles startFetcher rejection branch during startup', async () => {
    const { processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: false, fetcher: true },
      startFetcherError: new Error('fetcher down'),
    });

    expect(loggerMock.error).toHaveBeenCalledWith(
      '[Fetcher] Failed to start',
      expect.any(Error),
    );
    expect(processExitSpy).toHaveBeenCalledWith(1);
  });

  test('shutdown returns early when already shutting down', async () => {
    const { registeredSignals, processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: false, fetcher: true },
    });

    const sigtermHandler = registeredSignals.get('SIGTERM');

    await sigtermHandler();
    await sigtermHandler();

    expect(mongoMocks.disconnectClient).toHaveBeenCalledTimes(1);
    expect(awsMocks.destroyS3Client).toHaveBeenCalledTimes(1);
    expect(pgUtilsMocks.closePgPools).toHaveBeenCalledTimes(1);
    expect(processExitSpy).toHaveBeenCalledWith(0);
  });

  test('shutdown logs error branch and exits with code 1 when cleanup fails', async () => {
    const { registeredSignals, processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: false, fetcher: true },
      disconnectError: new Error('disconnect fail'),
    });

    const sigintHandler = registeredSignals.get('SIGINT');
    await sigintHandler();

    expect(loggerMock.error).toHaveBeenCalledWith(
      '[SHUTDOWN] Failed',
      expect.any(Error),
    );
    expect(processExitSpy).toHaveBeenCalledWith(1);
  });

  test('logs startup failure and exits when initAgenda rejects', async () => {
    const { processExitSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: true, fetcher: false },
      initAgendaError: new Error('agenda down'),
    });

    expect(loggerMock.error).toHaveBeenCalledWith(
      expect.stringContaining('Startup failed: Error: agenda down'),
    );
    expect(processExitSpy).toHaveBeenCalledWith(1);
  });

  test('starts API listener when apiServer role is enabled', async () => {
    const { appListenSpy } = await loadIndexModule({
      nodeEnv: 'integration',
      roles: { apiServer: true, fetcher: false },
      mockListen: true,
    });

    expect(appListenSpy).toHaveBeenCalledWith(0, expect.any(Function));
    expect(loggerMock.debug).toHaveBeenCalledWith(
      expect.stringContaining('API Server listening at port 0'),
    );
  });
});
