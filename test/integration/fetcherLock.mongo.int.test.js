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
  describe,
  expect,
  jest,
  test,
} from '@jest/globals';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';

jest.setTimeout(120000);

const LOCK_LIFETIME_MS = 4000;
const LONG_JOB_MS = LOCK_LIFETIME_MS * 3.25;
const PROCESS_EVERY_MS = 200;

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

describe('Job lock renewal with Agenda and MongoDB', () => {
  let container;
  let client;
  let agenda;
  let uri;
  let collection;
  let executions;
  let running;
  let maxRunning;
  let jobDurationMs;
  const scope = { service: 'svcA', servicePath: '/public' };
  const agendaErrors = [];
  const logger = {
    debug: jest.fn(),
    info: jest.fn(),
    warn: jest.fn(),
    error: jest.fn(),
  };

  async function runJob(fdaId) {
    executions.push(fdaId);
    running += 1;
    maxRunning = Math.max(maxRunning, running);
    await wait(jobDurationMs);
    running -= 1;
  }

  async function waitFor(condition, timeoutMs = 60000) {
    const deadline = Date.now() + timeoutMs;
    while (!(await condition())) {
      if (Date.now() > deadline) {
        throw new Error('Timed out waiting for condition');
      }
      await wait(50);
    }
  }

  const jobsLeft = () => collection.countDocuments({ lockedAt: { $ne: null } });

  function resetState() {
    executions = [];
    running = 0;
    maxRunning = 0;
    jobDurationMs = 100;
    agendaErrors.length = 0;
    jest.clearAllMocks();
  }

  beforeAll(async () => {
    resetState();
    container = await new GenericContainer('mongo:8.0')
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage(/Waiting for connections/))
      .start();
    uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/fetcher-lock-test`;
    client = new MongoClient(uri, { serverSelectionTimeoutMS: 10000 });
    await client.connect();
    collection = client.db().collection('agendaJobs');

    await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
      config: {
        mongo: { uri },
        fetcher: { maxConcurrentRefreshJobs: 1, heartbeatIntervalMs: 0 },
      },
    }));
    await jest.unstable_mockModule('../../src/lib/fda.js', () => ({
      processFDAAsync: runJob,
      cleanPartition: jest.fn(),
      processUploadFDAJob: ({ fdaId }) => runJob(fdaId),
    }));
    await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
      getBasicLogger: () => logger,
      createChildLogger: () => logger,
      runWithLogger: (jobLogger, callback) => callback(),
    }));

    const { initAgenda } = await import('../../src/lib/jobs.js');
    agenda = initAgenda();
    agenda.processEvery(PROCESS_EVERY_MS);
    agenda.defaultLockLifetime(LOCK_LIFETIME_MS);
    agenda.on('error', (error) => agendaErrors.push(error));
    const { startFetcher } = await import('../../src/fetcher.js');
    await startFetcher();
  });

  afterEach(async () => {
    await waitFor(async () => running === 0 && (await jobsLeft()) === 0);
    await collection.deleteMany({});
    resetState();
  });

  afterAll(async () => {
    await agenda?.stop(true);
    await client?.close();
    await container?.stop();
  });

  test.each(['refresh-fda', 'upload-fda'])(
    'a %s job longer than the lock lifetime runs only once and is removed',
    async (jobName) => {
      jobDurationMs = LONG_JOB_MS;
      await agenda.now(jobName, { ...scope, fdaId: 'fdaLong' });

      await waitFor(() => executions.length > 0);
      await waitFor(() => running === 0);
      await waitFor(async () => (await collection.countDocuments({})) === 0);

      expect(executions).toEqual(['fdaLong']);
      expect(maxRunning).toBe(1);
      expect(agendaErrors).toEqual([]);
      expect(logger.info).toHaveBeenCalledWith(
        expect.objectContaining({ job: jobName, fdaId: 'fdaLong' }),
        '[Jobs] Job still running, lock renewed',
      );
    },
  );

  test('jobs longer than the lock lifetime respect the refresh concurrency', async () => {
    jobDurationMs = LONG_JOB_MS;
    await agenda.now('refresh-fda', { ...scope, fdaId: 'fdaFirst' });
    await agenda.now('refresh-fda', { ...scope, fdaId: 'fdaSecond' });

    await waitFor(async () => (await collection.countDocuments({})) === 0);

    expect([...executions].sort()).toEqual(['fdaFirst', 'fdaSecond']);
    expect(maxRunning).toBe(1);
    expect(agendaErrors).toEqual([]);
  });

  test('jobs that start after waiting in the queue with an aged lock run only once', async () => {
    jobDurationMs = LOCK_LIFETIME_MS * 0.8;
    const fdaIds = Array.from({ length: 10 }, (_, i) => `fdaQueued${i}`);
    for (const fdaId of fdaIds) {
      await agenda.now('upload-fda', { ...scope, fdaId });
    }

    await waitFor(async () => (await collection.countDocuments({})) === 0);

    expect([...executions].sort()).toEqual(fdaIds);
    expect(agendaErrors).toEqual([]);
  });

  test('a recurring job is left unlocked when it finishes', async () => {
    jobDurationMs = LONG_JOB_MS;
    const job = agenda.create('refresh-fda-recurring', {
      ...scope,
      fdaId: 'fdaRecurring',
    });
    job.repeatEvery('1 hour');
    await job.save();

    await waitFor(() => executions.length > 0);
    await waitFor(() => running === 0);
    await waitFor(async () => (await jobsLeft()) === 0);
    await wait(LOCK_LIFETIME_MS * 2);

    const stored = await collection.findOne({ name: 'refresh-fda-recurring' });
    expect(stored.lockedAt ?? null).toBeNull();
    expect(stored.nextRunAt.getTime()).toBeGreaterThan(Date.now());
    expect(executions).toEqual(['fdaRecurring']);
  });

  test('a recurring job longer than its interval does not overlap with itself', async () => {
    jobDurationMs = LONG_JOB_MS;
    const job = agenda.create('refresh-fda-recurring', {
      ...scope,
      fdaId: 'fdaFrequent',
    });
    job.repeatEvery('1 second');
    await job.save();

    await waitFor(() => executions.length > 0);
    await waitFor(() => running === 0 || executions.length > 1);
    await collection.deleteMany({});

    expect(maxRunning).toBe(1);
    expect(agendaErrors).toEqual([]);
  });

  test('a job whose process died is recovered once its lock expires', async () => {
    const lockedAt = new Date();
    await collection.insertOne({
      name: 'refresh-fda',
      type: 'normal',
      priority: 0,
      data: { ...scope, fdaId: 'fdaOrphan' },
      lockedAt,
      lastRunAt: lockedAt,
      nextRunAt: null,
    });

    await waitFor(() => executions.length > 0);

    expect(Date.now() - lockedAt.getTime()).toBeGreaterThanOrEqual(
      LOCK_LIFETIME_MS,
    );
    expect(executions).toEqual(['fdaOrphan']);
  });

  test('another instance does not take a job that is still running', async () => {
    jobDurationMs = LONG_JOB_MS;
    const takenByCompetitor = jest.fn();
    await agenda.now('refresh-fda', { ...scope, fdaId: 'fdaShared' });
    await waitFor(() => executions.length > 0);

    const { Agenda } = await import('agenda');
    const { MongoBackend } = await import('@agendajs/mongo-backend');
    const competitor = new Agenda({
      backend: new MongoBackend({ address: uri, collection: 'agendaJobs' }),
      processEvery: PROCESS_EVERY_MS,
      defaultLockLifetime: LOCK_LIFETIME_MS,
      removeOnComplete: true,
    });
    competitor.define('refresh-fda', (job) => {
      takenByCompetitor(job.attrs.data.fdaId);
    });
    await competitor.start();
    try {
      await waitFor(async () => (await collection.countDocuments({})) === 0);
    } finally {
      await competitor.stop(true);
    }

    expect(executions).toEqual(['fdaShared']);
    expect(takenByCompetitor).not.toHaveBeenCalled();
  });
});
