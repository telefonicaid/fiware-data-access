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

const LOCK_LIFETIME_MS = 9000;
const RENEWAL_INTERVAL_MS = LOCK_LIFETIME_MS / 3;

const agendaInstance = {
  definitions: { 'refresh-fda': { lockLifetime: LOCK_LIFETIME_MS } },
  on: jest.fn(),
  drain: jest.fn().mockResolvedValue(undefined),
};

const loggerMock = {
  error: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
};

const agendaCtorMock = jest.fn(() => agendaInstance);
const mongoBackendCtorMock = jest.fn(() => ({ mocked: true }));

async function loadJobsModule() {
  jest.resetModules();

  agendaCtorMock.mockClear();
  mongoBackendCtorMock.mockClear();
  agendaInstance.on.mockClear();
  agendaInstance.drain.mockClear();
  loggerMock.error.mockClear();
  loggerMock.info.mockClear();
  loggerMock.warn.mockClear();

  await jest.unstable_mockModule('agenda', () => ({
    Agenda: agendaCtorMock,
  }));

  await jest.unstable_mockModule('@agendajs/mongo-backend', () => ({
    MongoBackend: mongoBackendCtorMock,
  }));

  await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
    config: {
      mongo: {
        uri: 'mongodb://mongo:27017/fda-tests',
      },
    },
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    getBasicLogger: () => loggerMock,
  }));

  return import('../../src/lib/jobs.js');
}

describe('jobs', () => {
  test('initAgenda is idempotent and wires backend with expected settings', async () => {
    const { initAgenda } = await loadJobsModule();

    const first = initAgenda();
    const second = initAgenda();

    expect(first).toBe(second);
    expect(mongoBackendCtorMock).toHaveBeenCalledWith({
      address: 'mongodb://mongo:27017/fda-tests',
      collection: 'agendaJobs',
    });
    expect(agendaCtorMock).toHaveBeenCalledWith({
      backend: { mocked: true },
      removeOnComplete: true,
    });
    expect(agendaInstance.on).toHaveBeenCalledWith(
      'error',
      expect.any(Function),
    );
  });

  test('getAgenda throws before initAgenda', async () => {
    const { getAgenda } = await loadJobsModule();

    expect(() => getAgenda()).toThrow('Agenda not initialized');
  });

  test('getAgenda returns initialized agenda', async () => {
    const { getAgenda, initAgenda } = await loadJobsModule();

    const agenda = initAgenda();

    expect(getAgenda()).toBe(agenda);
  });

  test('shutdownAgenda drains initialized agenda and logs completion', async () => {
    const { initAgenda, shutdownAgenda } = await loadJobsModule();

    initAgenda();
    await shutdownAgenda();

    expect(agendaInstance.drain).toHaveBeenCalledTimes(1);
    expect(loggerMock.info).toHaveBeenCalledWith('[Jobs] Agenda drained');
  });

  test('shutdownAgenda is a no-op when initAgenda has not been called', async () => {
    const { shutdownAgenda } = await loadJobsModule();

    await shutdownAgenda();

    expect(agendaInstance.drain).not.toHaveBeenCalled();
  });

  describe('keepAlive', () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    test('renews at every interval while the work runs and stops when it ends', async () => {
      const { keepAlive } = await loadJobsModule();
      const renew = jest.fn().mockResolvedValue(undefined);
      let finishWork;
      const running = keepAlive(
        renew,
        1000,
        () =>
          new Promise((resolve) => {
            finishWork = resolve;
          }),
      );

      await jest.advanceTimersByTimeAsync(3500);
      expect(renew).toHaveBeenCalledTimes(3);

      finishWork('done');
      await expect(running).resolves.toBe('done');
      await jest.advanceTimersByTimeAsync(3000);
      expect(renew).toHaveBeenCalledTimes(3);
    });

    test('a renewal that rejects is logged and does not fail the work', async () => {
      const { keepAlive } = await loadJobsModule();
      const error = new Error('mongo down');
      const renew = jest
        .fn()
        .mockRejectedValueOnce(error)
        .mockResolvedValue(undefined);
      let finishWork;
      const running = keepAlive(
        renew,
        1000,
        () =>
          new Promise((resolve) => {
            finishWork = resolve;
          }),
      );

      await jest.advanceTimersByTimeAsync(2500);
      finishWork('done');

      await expect(running).resolves.toBe('done');
      expect(renew).toHaveBeenCalledTimes(2);
      expect(loggerMock.warn).toHaveBeenCalledWith(
        { err: error },
        '[Jobs] Renewal failed',
      );
    });

    test('propagates the error of the work and stops renewing', async () => {
      const { keepAlive } = await loadJobsModule();
      const renew = jest.fn().mockResolvedValue(undefined);

      await expect(
        keepAlive(renew, 1000, async () => {
          throw new Error('fetch failed');
        }),
      ).rejects.toThrow('fetch failed');
      await jest.advanceTimersByTimeAsync(3000);

      expect(renew).not.toHaveBeenCalled();
    });
  });

  describe('keepJobLocked', () => {
    let keepJobLocked;
    let job;
    let finishWork;
    let failWork;

    beforeEach(async () => {
      const jobs = await loadJobsModule();
      jobs.initAgenda();
      keepJobLocked = jobs.keepJobLocked;
      job = {
        attrs: {
          name: 'refresh-fda',
          data: { service: 'svcA', servicePath: '/public', fdaId: 'fdaA' },
        },
        touch: jest.fn().mockResolvedValue(undefined),
      };
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    const pendingWork = () =>
      new Promise((resolve, reject) => {
        finishWork = resolve;
        failWork = reject;
      });

    test('renews the lock once, before starting, for a short job', async () => {
      const work = jest.fn(async () => {
        expect(job.touch).toHaveBeenCalledTimes(1);
        return 'done';
      });

      await expect(keepJobLocked(job, work)).resolves.toBe('done');
      await jest.advanceTimersByTimeAsync(LOCK_LIFETIME_MS);

      expect(work).toHaveBeenCalledTimes(1);
      expect(job.touch).toHaveBeenCalledTimes(1);
      expect(loggerMock.info).not.toHaveBeenCalled();
    });

    test('a failed renewal before starting does not prevent the job from running', async () => {
      job.touch.mockRejectedValueOnce(new Error('mongo down'));

      await expect(keepJobLocked(job, async () => 'done')).resolves.toBe(
        'done',
      );

      expect(loggerMock.warn).toHaveBeenCalledTimes(1);
    });

    test('renews the lock three times per lock lifetime while the job runs', async () => {
      const running = keepJobLocked(job, pendingWork);

      await jest.advanceTimersByTimeAsync(LOCK_LIFETIME_MS * 2);

      expect(job.touch).toHaveBeenCalledTimes(7);
      expect(loggerMock.info).toHaveBeenCalledWith(
        {
          job: 'refresh-fda',
          service: 'svcA',
          servicePath: '/public',
          fdaId: 'fdaA',
          durationMs: RENEWAL_INTERVAL_MS,
        },
        '[Jobs] Job still running, lock renewed',
      );

      finishWork();
      await running;
    });

    test('stops renewing when the job finishes', async () => {
      const running = keepJobLocked(job, pendingWork);
      await jest.advanceTimersByTimeAsync(RENEWAL_INTERVAL_MS);
      finishWork();
      await running;

      await jest.advanceTimersByTimeAsync(LOCK_LIFETIME_MS);

      expect(job.touch).toHaveBeenCalledTimes(2);
    });

    test('stops renewing and propagates the error when the job fails', async () => {
      const running = keepJobLocked(job, pendingWork);
      const rejection = expect(running).rejects.toThrow('fetch failed');
      await jest.advanceTimersByTimeAsync(RENEWAL_INTERVAL_MS);
      failWork(new Error('fetch failed'));
      await rejection;

      await jest.advanceTimersByTimeAsync(LOCK_LIFETIME_MS);

      expect(job.touch).toHaveBeenCalledTimes(2);
    });

    test('a failed renewal is logged and retried without failing the job', async () => {
      const error = new Error('mongo down');
      job.touch.mockResolvedValueOnce(undefined).mockRejectedValueOnce(error);
      const running = keepJobLocked(job, pendingWork);

      await jest.advanceTimersByTimeAsync(RENEWAL_INTERVAL_MS * 2);

      expect(loggerMock.warn).toHaveBeenCalledWith(
        expect.objectContaining({ fdaId: 'fdaA', err: error }),
        '[Jobs] Could not renew job lock',
      );
      expect(job.touch).toHaveBeenCalledTimes(3);

      finishWork('done');
      await expect(running).resolves.toBe('done');
    });

    test('waits for the renewal in flight before finishing and does not overlap renewals', async () => {
      let finishTouch;
      job.touch.mockResolvedValueOnce(undefined).mockImplementation(
        () =>
          new Promise((resolve) => {
            finishTouch = resolve;
          }),
      );
      const onFinish = jest.fn();
      const running = keepJobLocked(job, pendingWork).then(onFinish);

      await jest.advanceTimersByTimeAsync(LOCK_LIFETIME_MS);
      expect(job.touch).toHaveBeenCalledTimes(2);

      finishWork();
      await jest.advanceTimersByTimeAsync(0);
      expect(onFinish).not.toHaveBeenCalled();

      finishTouch();
      await running;
      expect(onFinish).toHaveBeenCalledTimes(1);
    });
  });
});
