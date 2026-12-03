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
  beforeAll,
  beforeEach,
  describe,
  expect,
  jest,
  test,
} from '@jest/globals';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';

jest.setTimeout(120000);

describe('FDA fetch lock with MongoDB', () => {
  let container;
  let client;
  let collection;
  let mongo;
  const originalUri = process.env.FDA_MONGO_URI;
  const scope = { service: 'locks', servicePath: '/a', fdaId: 'fda1' };
  const lockOf = (owner, target = scope) => ({ ...target, owner });
  const findFDA = (target = scope) => collection.findOne(target);
  const expireLock = (target = scope) =>
    collection.updateOne(target, {
      $set: { 'fetchLock.expiresAt': new Date(Date.now() - 1000) },
    });

  beforeAll(async () => {
    container = await new GenericContainer('mongo:8.0')
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage(/Waiting for connections/))
      .start();
    process.env.FDA_MONGO_URI = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/fetch-lock-test`;
    client = new MongoClient(process.env.FDA_MONGO_URI, {
      serverSelectionTimeoutMS: 10000,
    });
    await client.connect();
    collection = client.db().collection('fdas');
    mongo = await import('../../src/lib/utils/mongo.js');
  });

  beforeEach(async () => {
    await collection.deleteMany({});
    await collection.insertMany(
      [
        scope,
        { ...scope, fdaId: 'fda2' },
        { ...scope, servicePath: '/b' },
        { ...scope, service: 'other' },
      ].map((target) => ({ ...target, status: 'completed', progress: 100 })),
    );
  });

  afterAll(async () => {
    await mongo?.disconnectClient();
    await client?.close();
    await container?.stop();
    if (originalUri === undefined) {
      delete process.env.FDA_MONGO_URI;
    } else {
      process.env.FDA_MONGO_URI = originalUri;
    }
  });

  test('only one of many concurrent claims of the same FDA gets the lock', async () => {
    const results = await Promise.allSettled(
      Array.from({ length: 10 }, (_, i) =>
        mongo.claimFDAForFetch(lockOf(`owner-${i}`)),
      ),
    );

    const claimed = results.filter(({ value }) => value === true);
    const busy = results.filter(
      ({ status, reason }) =>
        status === 'rejected' && reason.type === 'FDABusy',
    );
    expect(claimed).toHaveLength(1);
    expect(busy).toHaveLength(9);
    expect(await findFDA()).toMatchObject({
      status: 'fetching',
      progress: 10,
      fetchLock: { owner: expect.stringMatching(/^owner-\d$/) },
    });
  });

  test('FDAs of another fdaId, servicePath or service are locked independently', async () => {
    await mongo.claimFDAForFetch(lockOf('owner-a'));

    for (const target of [
      { ...scope, fdaId: 'fda2' },
      { ...scope, servicePath: '/b' },
      { ...scope, service: 'other' },
    ]) {
      await expect(
        mongo.claimFDAForFetch(lockOf('owner-b', target)),
      ).resolves.toBe(true);
    }
    expect((await findFDA()).fetchLock.owner).toBe('owner-a');
  });

  test('a refresh reserved by the API without a lock can be claimed by its job', async () => {
    await collection.updateOne(scope, {
      $set: { status: 'fetching', progress: 0 },
    });

    await expect(mongo.claimFDAForFetch(lockOf('owner-a'))).resolves.toBe(true);
  });

  test('an expired lock, left by a process that died, can be claimed again', async () => {
    await mongo.claimFDAForFetch(lockOf('owner-dead'));
    await expireLock();

    await expect(mongo.claimFDAForFetch(lockOf('owner-new'))).resolves.toBe(
      true,
    );
    expect((await findFDA()).fetchLock.owner).toBe('owner-new');
  });

  test.each([
    ['missing', () => collection.deleteOne(scope)],
    [
      'being deleted',
      () => collection.updateOne(scope, { $set: { status: 'deleting' } }),
    ],
  ])('an FDA that is %s is not claimed', async (_case, prepare) => {
    await prepare();

    await expect(mongo.claimFDAForFetch(lockOf('owner-a'))).resolves.toBe(
      false,
    );
  });

  test('renewing extends the lease of the owner only', async () => {
    await mongo.claimFDAForFetch(lockOf('owner-a'));
    await expireLock();

    await expect(mongo.renewFetchLock(lockOf('owner-b'))).resolves.toBe(false);
    await expect(mongo.renewFetchLock(lockOf('owner-a'))).resolves.toBe(true);

    const { fetchLock } = await findFDA();
    expect(fetchLock.owner).toBe('owner-a');
    expect(fetchLock.expiresAt.getTime()).toBeGreaterThan(
      Date.now() + 9 * 60 * 1000,
    );
    await expect(
      mongo.claimFDAForFetch(lockOf('owner-b')),
    ).rejects.toMatchObject({ type: 'FDABusy' });
  });

  test('a lock can only be released by its owner', async () => {
    await mongo.claimFDAForFetch(lockOf('owner-a'));

    await mongo.releaseFetchLock(lockOf('owner-b'));
    expect((await findFDA()).fetchLock.owner).toBe('owner-a');

    await mongo.releaseFetchLock(lockOf('owner-a'));
    expect((await findFDA()).fetchLock).toBeUndefined();
    await expect(mongo.claimFDAForFetch(lockOf('owner-b'))).resolves.toBe(true);
  });

  test('the owner completes the refresh and releases the lock in the same write', async () => {
    await collection.updateOne(scope, { $set: { error: 'previous failure' } });
    await mongo.claimFDAForFetch(lockOf('owner-a'));

    await expect(
      mongo.updateFDAStatus({
        ...scope,
        status: 'completed',
        progress: 100,
        lastRefresh: { durationMs: 1, bytesFetched: 2 },
        fetchLockOwner: 'owner-a',
      }),
    ).resolves.toBe(true);

    const fda = await findFDA();
    expect(fda).toMatchObject({ status: 'completed', progress: 100 });
    expect(fda.fetchLock).toBeUndefined();
    expect(fda.error).toBeUndefined();
  });

  test('a refresh that lost its lock cannot overwrite the status of the one that holds it', async () => {
    await mongo.claimFDAForFetch(lockOf('owner-stale'));
    await expireLock();
    await mongo.claimFDAForFetch(lockOf('owner-new'));

    await expect(
      mongo.updateFDAStatus({
        ...scope,
        status: 'completed',
        progress: 100,
        lastRefresh: { durationMs: 1, bytesFetched: 2 },
        fetchLockOwner: 'owner-stale',
      }),
    ).resolves.toBe(false);
    await expect(
      mongo.updateFDAStatus({
        ...scope,
        status: 'failed',
        progress: 0,
        error: 'stale',
        fetchLockOwner: 'owner-stale',
      }),
    ).resolves.toBe(false);
    await expect(mongo.renewFetchLock(lockOf('owner-stale'))).resolves.toBe(
      false,
    );

    const fda = await findFDA();
    expect(fda).toMatchObject({
      status: 'fetching',
      fetchLock: { owner: 'owner-new' },
    });
    expect(fda.error).toBeUndefined();
  });
});
