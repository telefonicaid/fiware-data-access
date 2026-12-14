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
  describe,
  expect,
  jest,
  test,
} from '@jest/globals';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';

jest.setTimeout(120000);

describe('Age of running Agenda jobs', () => {
  let container;
  let client;
  let mongo;
  const originalUri = process.env.FDA_MONGO_URI;

  beforeAll(async () => {
    container = await new GenericContainer('mongo:8.0')
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage(/Waiting for connections/))
      .start();
    process.env.FDA_MONGO_URI = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/agenda-running-test`;
    client = new MongoClient(process.env.FDA_MONGO_URI, {
      serverSelectionTimeoutMS: 10000,
    });
    await client.connect();
    mongo = await import('../../src/lib/utils/mongo.js');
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

  test('counts only started jobs that have not finished, by the oldest start of each name', async () => {
    const now = Date.now();
    const ago = (seconds) => new Date(now - seconds * 1000);

    await client
      .db()
      .collection('agendaJobs')
      .insertMany([
        { name: 'refresh-fda', lockedAt: ago(0), lastRunAt: ago(120) },
        { name: 'refresh-fda', lockedAt: ago(0), lastRunAt: ago(10) },
        { name: 'upload-fda', lockedAt: ago(0), nextRunAt: ago(5) },
        {
          name: 'refresh-fda-recurring',
          lockedAt: ago(0),
          lastRunAt: ago(3600),
          lastFinishedAt: ago(3500),
        },
        {
          name: 'consistency-refresh-fda-recurring',
          lockedAt: ago(0),
          lastRunAt: ago(30),
          lastFinishedAt: ago(3600),
        },
        {
          name: 'clean-partition-recurring',
          lockedAt: null,
          lastRunAt: ago(100),
          lastFinishedAt: ago(90),
        },
      ]);

    const { agenda } = await mongo.getOperationalCollectionsSnapshot();
    const ages = Object.fromEntries(
      agenda.runningMaxAge.map(({ name, seconds }) => [name, seconds]),
    );

    expect(Object.keys(ages).sort()).toEqual([
      'consistency-refresh-fda-recurring',
      'refresh-fda',
    ]);
    expect(ages['refresh-fda']).toBeGreaterThanOrEqual(120);
    expect(ages['refresh-fda']).toBeLessThan(130);
    expect(ages['consistency-refresh-fda-recurring']).toBeGreaterThanOrEqual(
      30,
    );
    expect(ages['consistency-refresh-fda-recurring']).toBeLessThan(40);
  });
});
