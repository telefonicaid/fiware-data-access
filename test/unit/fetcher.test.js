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

const agendaMock = {
  define: jest.fn(),
  start: jest.fn().mockResolvedValue(undefined),
};

const getAgendaMock = jest.fn(() => agendaMock);
const keepJobLockedMock = jest.fn((job, work) => work());
const processFDAAsyncMock = jest.fn().mockResolvedValue(undefined);
const processUploadFDAJobMock = jest.fn().mockResolvedValue(undefined);
const loggerMock = {
  debug: jest.fn(),
  info: jest.fn(),
  error: jest.fn(),
};
const childLoggerMock = {
  warn: jest.fn(),
  info: jest.fn(),
  error: jest.fn(),
};
const runWithLoggerMock = jest.fn(async (logger, fn) => fn());
const cleanPartitionMock = jest.fn();
const getDuckDBMemorySnapshotMock = jest.fn().mockResolvedValue(null);
const formatDuckDBMemoryMock = jest.fn((snapshot) =>
  snapshot ? { duckdbUsedBytes: snapshot.usedBytes } : {},
);

async function loadFetcherModule() {
  jest.resetModules();

  agendaMock.define.mockClear();
  agendaMock.start.mockClear();
  getAgendaMock.mockClear();
  keepJobLockedMock.mockClear();
  processFDAAsyncMock.mockClear();
  processUploadFDAJobMock.mockClear();
  cleanPartitionMock.mockClear();
  loggerMock.debug.mockClear();
  loggerMock.info.mockClear();
  loggerMock.error.mockClear();
  childLoggerMock.warn.mockClear();
  childLoggerMock.info.mockClear();
  childLoggerMock.error.mockClear();
  runWithLoggerMock.mockClear();

  await jest.unstable_mockModule('../../src/lib/jobs.js', () => ({
    getAgenda: getAgendaMock,
    keepJobLocked: keepJobLockedMock,
  }));

  await jest.unstable_mockModule('../../src/lib/fda.js', () => ({
    processFDAAsync: processFDAAsyncMock,
    cleanPartition: cleanPartitionMock,
    processUploadFDAJob: processUploadFDAJobMock,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    getBasicLogger: () => loggerMock,
    createChildLogger: jest.fn(() => childLoggerMock),
    runWithLogger: runWithLoggerMock,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/db.js', () => ({
    getDuckDBMemorySnapshot: getDuckDBMemorySnapshotMock,
    formatDuckDBMemory: formatDuckDBMemoryMock,
  }));

  return import('../../src/fetcher.js');
}

describe('fetcher', () => {
  let setIntervalSpy;

  beforeEach(() => {
    setIntervalSpy = jest.spyOn(globalThis, 'setInterval');
  });

  afterEach(() => {
    for (const { value } of setIntervalSpy.mock.results) {
      clearInterval(value);
    }
    setIntervalSpy.mockRestore();
  });

  function getHandler(jobName) {
    const call = agendaMock.define.mock.calls.find(
      ([name]) => name === jobName,
    );
    if (!call) {
      throw new Error(`Handler for job "${jobName}" not found`);
    }

    return call[1];
  }

  describe('heartbeat', () => {
    afterEach(() => {
      jest.useRealTimers();
    });

    test('logs DuckDB memory at info level on every interval', async () => {
      const { startFetcher } = await loadFetcherModule();
      const { config } = await import('../../src/lib/fdaConfig.js');
      getDuckDBMemorySnapshotMock.mockResolvedValue({
        usedBytes: 512,
        limitBytes: 1024,
        tempBytes: 0,
        byTag: {},
      });

      jest.useFakeTimers();
      await startFetcher();
      await jest.advanceTimersByTimeAsync(config.fetcher.heartbeatIntervalMs);

      expect(loggerMock.info).toHaveBeenCalledWith(
        { duckdbUsedBytes: 512 },
        '[Fetcher] Heartbeat: alive',
      );
    });

    test('still logs the heartbeat when DuckDB is not initialised', async () => {
      const { startFetcher } = await loadFetcherModule();
      const { config } = await import('../../src/lib/fdaConfig.js');
      getDuckDBMemorySnapshotMock.mockResolvedValue(null);

      jest.useFakeTimers();
      await startFetcher();
      await jest.advanceTimersByTimeAsync(config.fetcher.heartbeatIntervalMs);

      expect(loggerMock.info).toHaveBeenCalledWith(
        {},
        '[Fetcher] Heartbeat: alive',
      );
    });
  });

  test('startFetcher registers refresh job and starts agenda', async () => {
    const { startFetcher } = await loadFetcherModule();

    await startFetcher();

    expect(getAgendaMock).toHaveBeenCalledTimes(1);
    expect(agendaMock.define).toHaveBeenCalledWith(
      'refresh-fda',
      expect.any(Function),
      expect.objectContaining({
        concurrency: 1,
        lockLimit: 1,
      }),
    );
    expect(agendaMock.define).toHaveBeenCalledWith(
      'refresh-fda-recurring',
      expect.any(Function),
      expect.objectContaining({
        concurrency: 1,
        lockLimit: 1,
      }),
    );
    expect(agendaMock.define).toHaveBeenCalledWith(
      'consistency-refresh-fda-recurring',
      expect.any(Function),
      expect.objectContaining({
        concurrency: 1,
        lockLimit: 1,
      }),
    );
    expect(agendaMock.start).toHaveBeenCalledTimes(1);
    expect(loggerMock.info).toHaveBeenCalledWith('[Fetcher] Agenda started');
  });

  test.each([
    ['refresh-fda', processFDAAsyncMock],
    ['refresh-fda-recurring', processFDAAsyncMock],
    ['consistency-refresh-fda-recurring', processFDAAsyncMock],
    ['clean-partition', cleanPartitionMock],
    ['clean-partition-recurring', cleanPartitionMock],
    ['upload-fda', processUploadFDAJobMock],
  ])('%s keeps its lock while it runs', async (jobName, processMock) => {
    const { startFetcher } = await loadFetcherModule();
    keepJobLockedMock.mockImplementationOnce(() => undefined);
    await startFetcher();
    const handler = getHandler(jobName);
    const job = { attrs: { name: jobName, data: { fdaId: 'fdaA' } } };

    await handler(job);

    expect(keepJobLockedMock).toHaveBeenCalledWith(job, expect.any(Function));
    expect(processMock).not.toHaveBeenCalled();

    await keepJobLockedMock.mock.calls[0][1]();

    expect(processMock).toHaveBeenCalledTimes(1);
  });

  test('every handler takes only the job, so Agenda does not expect a done callback', async () => {
    const { startFetcher } = await loadFetcherModule();
    await startFetcher();

    expect(agendaMock.define).toHaveBeenCalledTimes(6);
    for (const [, handler] of agendaMock.define.mock.calls) {
      expect(handler).toHaveLength(1);
    }
  });

  test('registered refresh handler delegates to processFDAAsync', async () => {
    const { startFetcher } = await loadFetcherModule();

    await startFetcher();

    const handler = getHandler('refresh-fda');

    await handler({
      attrs: {
        data: {
          fdaId: 'fdaA',
          query: 'SELECT 1',
          service: 'svcA',
          servicePath: '/public',
          timeColumn: 'timeinstant',
          refreshPolicy: {},
          objStgConf: {},
        },
      },
    });

    expect(processFDAAsyncMock).toHaveBeenCalledWith(
      'fdaA',
      'SELECT 1',
      'svcA',
      '/public',
      'timeinstant',
      {},
      {},
      undefined,
      undefined,
    );
  });

  describe('refresh jobs of an FDA that is being refreshed', () => {
    const buildJob = (name) => ({
      attrs: {
        name,
        data: {
          fdaId: 'fdaA',
          query: 'SELECT 1',
          service: 'svcA',
          servicePath: '/public',
          timeColumn: 'timeinstant',
          refreshPolicy: {},
          objStgConf: {},
        },
      },
    });

    const busy = () =>
      Object.assign(new Error('FDA fdaA is already being refreshed'), {
        status: 409,
        type: 'FDABusy',
      });
    const refreshJobs = [
      'refresh-fda',
      'refresh-fda-recurring',
      'consistency-refresh-fda-recurring',
    ];

    test.each(refreshJobs)(
      '%s rethrows FDABusy so that Agenda retries it',
      async (jobName) => {
        const { startFetcher } = await loadFetcherModule();
        const error = busy();
        processFDAAsyncMock.mockRejectedValueOnce(error);
        await startFetcher();

        await expect(getHandler(jobName)(buildJob(jobName))).rejects.toBe(
          error,
        );

        expect(childLoggerMock.info).toHaveBeenCalledWith(
          { fdaId: 'fdaA', retryInMs: 30000 },
          'FDA is being refreshed by another job, retrying later: refresh-fda',
        );
        expect(childLoggerMock.error).not.toHaveBeenCalled();
      },
    );

    test.each(refreshJobs)(
      '%s is retried after FDA_FETCHER_BUSY_RETRY_MS only while the FDA is busy',
      async (jobName) => {
        const { startFetcher } = await loadFetcherModule();
        await startFetcher();

        const [, , { backoff }] = agendaMock.define.mock.calls.find(
          ([name]) => name === jobName,
        );

        expect(backoff({ attempt: 1, error: busy() })).toBe(30000);
        expect(backoff({ attempt: 50, error: busy() })).toBe(30000);
        expect(backoff({ attempt: 1, error: new Error('boom') })).toBeNull();
      },
    );

    test('other refresh errors are logged and not retried', async () => {
      const { startFetcher } = await loadFetcherModule();
      processFDAAsyncMock.mockRejectedValueOnce(new Error('boom'));
      await startFetcher();

      await expect(
        getHandler('refresh-fda-recurring')(buildJob('refresh-fda-recurring')),
      ).resolves.toBeUndefined();

      expect(childLoggerMock.error).toHaveBeenCalledWith(
        expect.objectContaining({ fdaId: 'fdaA' }),
        'Job failed: refresh-fda',
      );
    });

    test.each(['clean-partition', 'clean-partition-recurring', 'upload-fda'])(
      '%s is not retried by Agenda',
      async (jobName) => {
        const { startFetcher } = await loadFetcherModule();
        await startFetcher();

        const [, , options] = agendaMock.define.mock.calls.find(
          ([name]) => name === jobName,
        );

        expect(options?.backoff).toBeUndefined();
      },
    );

    test.each([
      ['refresh-fda-recurring', 'recurring'],
      ['consistency-refresh-fda-recurring', 'consistency'],
    ])(
      '%s asks processFDAAsync to build its query when it runs',
      async (jobName, scheduledRefresh) => {
        const { startFetcher } = await loadFetcherModule();
        await startFetcher();

        await getHandler(jobName)(buildJob(jobName));

        expect(processFDAAsyncMock).toHaveBeenCalledWith(
          'fdaA',
          'SELECT 1',
          'svcA',
          '/public',
          'timeinstant',
          {},
          {},
          undefined,
          scheduledRefresh,
        );
      },
    );
  });

  test('registered clean partition handler delegates to cleanPartition', async () => {
    const { startFetcher } = await loadFetcherModule();

    await startFetcher();

    const handler = getHandler('clean-partition');

    await handler({
      attrs: {
        data: {
          fdaId: 'fdaA',
          service: 'svcA',
          servicePath: '/public',
          windowSize: 'day',
          objStgConf: {},
        },
      },
    });

    expect(cleanPartitionMock).toHaveBeenCalledWith(
      'svcA',
      'fdaA',
      'day',
      {},
      '/public',
    );
  });

  test('registered clean partition handler catches errors', async () => {
    const { startFetcher } = await loadFetcherModule();

    cleanPartitionMock.mockRejectedValueOnce(
      new Error('partition clean failed'),
    );

    await startFetcher();

    const handler = getHandler('clean-partition');

    await handler({
      attrs: {
        data: {
          fdaId: 'fdaA',
          service: 'svcA',
          servicePath: '/public',
          windowSize: 'day',
          objStgConf: {},
        },
      },
    });

    expect(childLoggerMock.error).toHaveBeenCalledWith(
      expect.objectContaining({
        err: expect.any(Error),
        fdaId: 'fdaA',
      }),
      'Job failed: clean-partition',
    );
  });

  test('registered upload handler delegates to processUploadFDAJob', async () => {
    const { startFetcher } = await loadFetcherModule();

    await startFetcher();

    const handler = getHandler('upload-fda');

    await handler({
      attrs: {
        data: {
          fdaId: 'fdaUploadA',
          service: 'svcA',
          servicePath: '/public',
          visibility: 'public',
          uploadKey: 'tmp/public/fdaUploadA.upload/file-id.csv',
          originalname: 'file.csv',
          mimetype: 'text/csv',
          description: 'upload test',
          timeColumn: 'event_date',
          objStgConf: { partition: 'day' },
          cached: true,
          defaultDataAccessEnabled: false,
        },
      },
    });

    expect(processUploadFDAJobMock).toHaveBeenCalledWith({
      fdaId: 'fdaUploadA',
      service: 'svcA',
      servicePath: '/public',
      visibility: 'public',
      uploadKey: 'tmp/public/fdaUploadA.upload/file-id.csv',
      tempFilePath: undefined,
      originalname: 'file.csv',
      mimetype: 'text/csv',
      description: 'upload test',
      timeColumn: 'event_date',
      objStgConf: { partition: 'day' },
      cached: true,
      defaultDataAccessEnabled: false,
    });
  });

  test('registered upload handler catches errors', async () => {
    const { startFetcher } = await loadFetcherModule();

    processUploadFDAJobMock.mockRejectedValueOnce(new Error('upload failed'));

    await startFetcher();

    const handler = getHandler('upload-fda');

    await handler({
      attrs: {
        data: {
          fdaId: 'fdaUploadA',
          service: 'svcA',
          servicePath: '/public',
        },
      },
    });

    expect(childLoggerMock.error).toHaveBeenCalledWith(
      expect.objectContaining({
        err: expect.any(Error),
        fdaId: 'fdaUploadA',
      }),
      'Job failed: upload-fda',
    );
  });
});
