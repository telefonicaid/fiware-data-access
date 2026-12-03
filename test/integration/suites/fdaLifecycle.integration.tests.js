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

import { describe, test, expect } from '@jest/globals';
import { MongoClient } from 'mongodb';

export function registerFdaLifecycleIntegrationTests({
  getBaseUrl,
  service,
  servicePath,
  visibility,
  fdaId,
  fdaId2,
  fdaIdSleep,
  httpReq,
  waitUntilFDACompleted,
  getMongoUri,
}) {
  describe('FDA lifecycle', () => {
    test('GET /fdas/:fdaId returns expected FDA', async () => {
      const baseUrl = getBaseUrl();
      const res = await httpReq({
        method: 'GET',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      if (res.status >= 400) {
        console.error(
          'GET /fdas/:fdaId failed:',
          res.status,
          res.json ?? res.text,
        );
      }
      expect(res.status).toBe(200);
      expect(Object.keys(res.json).length).toBeGreaterThan(0);
      expect(res.json.id).toBeUndefined();
      expect(res.json.fdaId).toBeUndefined();
      expect(res.json.service).toBeUndefined();
      expect(res.json.visibility).toBeUndefined();
      expect(res.json.servicePath).toBeUndefined();
    });

    test('PUT /fdas/:fdaID reuploads FDA', async () => {
      const baseUrl = getBaseUrl();

      const beforeRefresh = await httpReq({
        method: 'GET',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      expect(beforeRefresh.status).toBe(200);
      expect(typeof beforeRefresh.json.initFetch).toBe('string');
      expect(typeof beforeRefresh.json.lastFetch).toBe('string');

      const beforeInitFetchMs = Date.parse(beforeRefresh.json.initFetch);
      const beforeLastFetchMs = Date.parse(beforeRefresh.json.lastFetch);

      expect(Number.isNaN(beforeInitFetchMs)).toBe(false);
      expect(Number.isNaN(beforeLastFetchMs)).toBe(false);
      expect(beforeLastFetchMs).toBeGreaterThanOrEqual(beforeInitFetchMs);

      const res = await httpReq({
        method: 'PUT',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      if (res.status >= 400) {
        console.error(
          'PUT /fdas/:fdaId failed:',
          res.status,
          res.json ?? res.text,
        );
      }
      expect(res.status).toBe(202);
      await waitUntilFDACompleted({ baseUrl, service, fdaId });

      const afterRefresh = await httpReq({
        method: 'GET',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      expect(afterRefresh.status).toBe(200);
      expect(typeof afterRefresh.json.initFetch).toBe('string');
      expect(typeof afterRefresh.json.lastFetch).toBe('string');

      const afterInitFetchMs = Date.parse(afterRefresh.json.initFetch);
      const afterLastFetchMs = Date.parse(afterRefresh.json.lastFetch);

      expect(Number.isNaN(afterInitFetchMs)).toBe(false);
      expect(Number.isNaN(afterLastFetchMs)).toBe(false);
      expect(afterLastFetchMs).toBeGreaterThanOrEqual(afterInitFetchMs);
      expect(afterInitFetchMs).toBeGreaterThanOrEqual(beforeLastFetchMs);
    });

    test('PUT /fdas/:fdaId triggers AlreadyFetching if concurrent after creation', async () => {
      const baseUrl = getBaseUrl();

      await httpReq({
        method: 'POST',
        url: `${baseUrl}/${visibility}/fdas`,
        headers: { 'Fiware-Service': service },
        body: {
          id: fdaIdSleep,
          query: 'SELECT id, pg_sleep(3) FROM public.users',
          description: 'Sleep FDA for testing concurrent fetches',
        },
      });

      const put2 = await httpReq({
        method: 'PUT',
        url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
        headers: { 'Fiware-Service': service },
      });

      expect(put2.status).toBe(409);
      expect(put2.json.error).toBe('AlreadyFetching');

      await waitUntilFDACompleted({
        baseUrl,
        service,
        fdaId: fdaIdSleep,
        timeout: 30000,
      });
    });

    test('PUT /fdas/:fdaId triggers AlreadyFetching if concurrent after refresh', async () => {
      const baseUrl = getBaseUrl();
      const putReq = () =>
        httpReq({
          method: 'PUT',
          url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
          headers: { 'Fiware-Service': service },
        });

      // Both requests are fired truly concurrently; which one the server
      // processes first is not deterministic, so we can't assume which
      // response is the accepted one and which is the conflict.
      const [res1, res2] = await Promise.all([putReq(), putReq()]);
      const responses = [res1, res2];

      const conflict = responses.find((r) => r.status === 409);
      const accepted = responses.find((r) => r.status === 202);

      expect(conflict).toBeDefined();
      expect(conflict.json.error).toBe('AlreadyFetching');
      expect(accepted).toBeDefined();

      await waitUntilFDACompleted({
        baseUrl,
        service,
        fdaId: fdaIdSleep,
        timeout: 30000,
      });
    });

    test('PUT /fdas/:fdaId throws InvalidState if FDA in unexpected status', async () => {
      const baseUrl = getBaseUrl();
      const client = new MongoClient(getMongoUri());
      await client.connect();
      const collection = client.db().collection('fdas');

      await collection.updateOne(
        { fdaId: fdaIdSleep, service },
        { $set: { status: 'transforming' } },
      );

      const res = await httpReq({
        method: 'PUT',
        url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
        headers: { 'Fiware-Service': service },
      });

      expect(res.status).toBe(409);
      expect(res.json.error).toBe('InvalidState');

      await collection.updateOne(
        { fdaId: fdaIdSleep, service },
        { $set: { status: 'completed' } },
      );
      await client.close();
    });

    test('PUT /fdas/:fdaId waits for the refresh that holds the FDA lock and then refreshes', async () => {
      const baseUrl = getBaseUrl();
      const client = new MongoClient(getMongoUri());
      await client.connect();
      const collection = client.db().collection('fdas');
      const filter = { fdaId: fdaIdSleep, service };

      try {
        const before = await collection.findOne(filter);
        await collection.updateOne(filter, {
          $set: {
            fetchLock: {
              owner: 'another-refresh',
              expiresAt: new Date(Date.now() + 60000),
            },
          },
        });

        const put = await httpReq({
          method: 'PUT',
          url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
          headers: { 'Fiware-Service': service },
        });
        expect(put.status).toBe(202);

        await new Promise((resolve) => setTimeout(resolve, 2000));
        const waiting = await collection.findOne(filter);
        expect(waiting.status).toBe('fetching');
        expect(waiting.fetchLock.owner).toBe('another-refresh');
        expect(waiting.lastFetch).toEqual(before.lastFetch);

        const exposed = await httpReq({
          method: 'GET',
          url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
          headers: { 'Fiware-Service': service },
        });
        expect(exposed.json.fetchLock).toBeUndefined();

        await collection.updateOne(filter, { $unset: { fetchLock: '' } });
        const refreshed = await waitUntilFDACompleted({
          baseUrl,
          service,
          fdaId: fdaIdSleep,
          timeout: 30000,
        });

        expect(refreshed.status).toBe('completed');
        const after = await collection.findOne(filter);
        expect(after.fetchLock).toBeUndefined();
        expect(after.lastFetch.getTime()).toBeGreaterThan(
          before.lastFetch.getTime(),
        );
      } finally {
        await collection.updateOne(filter, { $unset: { fetchLock: '' } });
        await client.close();
      }
    });

    test('PUT /fdas/:fdaId takes over an expired FDA lock left by a Fetcher that died', async () => {
      const baseUrl = getBaseUrl();
      const client = new MongoClient(getMongoUri());
      await client.connect();
      const collection = client.db().collection('fdas');
      const filter = { fdaId: fdaIdSleep, service };

      try {
        const before = await collection.findOne(filter);
        await collection.updateOne(filter, {
          $set: {
            fetchLock: {
              owner: 'dead-fetcher',
              expiresAt: new Date(Date.now() - 1000),
            },
          },
        });

        const put = await httpReq({
          method: 'PUT',
          url: `${baseUrl}/${visibility}/fdas/${fdaIdSleep}`,
          headers: { 'Fiware-Service': service },
        });
        expect(put.status).toBe(202);

        const refreshed = await waitUntilFDACompleted({
          baseUrl,
          service,
          fdaId: fdaIdSleep,
          timeout: 30000,
        });

        expect(refreshed.status).toBe('completed');
        const after = await collection.findOne(filter);
        expect(after.fetchLock).toBeUndefined();
        expect(after.lastFetch.getTime()).toBeGreaterThan(
          before.lastFetch.getTime(),
        );
      } finally {
        await collection.updateOne(filter, { $unset: { fetchLock: '' } });
        await client.close();
      }
    });

    test('a failed refresh releases the FDA lock and does not block the next refresh', async () => {
      const baseUrl = getBaseUrl();
      const failingFdaId = `${fdaIdSleep}_failing`;
      const client = new MongoClient(getMongoUri());
      await client.connect();
      const collection = client.db().collection('fdas');
      const filter = { fdaId: failingFdaId, service };
      const fdaUrl = `${baseUrl}/${visibility}/fdas/${failingFdaId}`;
      const headers = { 'Fiware-Service': service };

      try {
        const create = await httpReq({
          method: 'POST',
          url: `${baseUrl}/${visibility}/fdas`,
          headers,
          body: {
            id: failingFdaId,
            query: 'SELECT id, missing_column FROM public.users',
            description: 'FDA whose fetch always fails',
            validationMode: 'unchecked',
          },
        });
        expect(create.status).toBe(202);

        const firstFetch = await waitUntilFDACompleted({
          baseUrl,
          service,
          fdaId: failingFdaId,
        });
        expect(firstFetch.status).toBe('failed');
        expect(firstFetch.error).toContain('missing_column');
        const afterFirstFetch = await collection.findOne(filter);
        expect(afterFirstFetch.fetchLock).toBeUndefined();

        const put = await httpReq({ method: 'PUT', url: fdaUrl, headers });
        expect(put.status).toBe(202);

        const refresh = await waitUntilFDACompleted({
          baseUrl,
          service,
          fdaId: failingFdaId,
        });
        expect(refresh.status).toBe('failed');
        const stored = await collection.findOne(filter);
        expect(stored.fetchLock).toBeUndefined();
        expect(stored.failedAt.getTime()).toBeGreaterThan(
          afterFirstFetch.failedAt.getTime(),
        );
      } finally {
        await httpReq({ method: 'DELETE', url: fdaUrl, headers });
        await client.close();
      }
    });

    test('DELETE /fdas/:fdaId returns FDAProcessing while initial fetch is running', async () => {
      const baseUrl = getBaseUrl();
      const fdaIdDeleteWhileFetching = `${fdaIdSleep}_delete`;
      const deleteReq = () =>
        httpReq({
          method: 'DELETE',
          url: `${baseUrl}/${visibility}/fdas/${fdaIdDeleteWhileFetching}`,
          headers: { 'Fiware-Service': service },
        });

      const create = await httpReq({
        method: 'POST',
        url: `${baseUrl}/${visibility}/fdas`,
        headers: { 'Fiware-Service': service },
        body: {
          id: fdaIdDeleteWhileFetching,
          query: 'SELECT id, pg_sleep(1) FROM public.users',
          description: 'Sleep FDA for testing delete while fetching',
        },
      });
      expect(create.status).toBe(202);

      const conflict = await deleteReq();
      expect(conflict.status).toBe(409);
      expect(conflict.json.error).toBe('FDAProcessing');

      await waitUntilFDACompleted({
        baseUrl,
        service,
        fdaId: fdaIdDeleteWhileFetching,
      });

      const deleted = await deleteReq();
      expect(deleted.status).toBe(204);
    });

    test('DELETE /fdas/:fdaId removes given FDA', async () => {
      const baseUrl = getBaseUrl();
      const deleteFDA = await httpReq({
        method: 'DELETE',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      if (deleteFDA.status >= 400) {
        console.error(
          'DELETE /fdas/:fdaId failed:',
          deleteFDA.status,
          deleteFDA.json ?? deleteFDA.text,
        );
      }
      expect(deleteFDA.status).toBe(204);

      const getFDA = await httpReq({
        method: 'GET',
        url: `${baseUrl}/${visibility}/fdas/${fdaId}`,
        headers: { 'Fiware-Service': service },
      });

      expect(getFDA.status).toBe(404);
    });

    test('MongoDB integration: POST /fdas + get /fdas/:fdaId', async () => {
      const baseUrl = getBaseUrl();
      const postFDA = await httpReq({
        method: 'POST',
        url: `${baseUrl}/${visibility}/fdas`,
        headers: {
          'Fiware-Service': service,
          'Fiware-ServicePath': servicePath,
        },
        body: {
          id: fdaId2,
          query: 'SELECT id, name, age FROM public.users ORDER BY id',
          description: 'users dataset',
          refreshPolicy: {
            type: 'interval',
            params: {
              refreshInterval: '1 hour',
            },
          },
        },
      });

      if (postFDA.status >= 400) {
        console.error(
          'POST /fdas failed:',
          postFDA.status,
          postFDA.json ?? postFDA.text,
        );
      }
      expect(postFDA.status).toBe(202);

      const completedFDA = await waitUntilFDACompleted({
        baseUrl,
        service,
        fdaId: fdaId2,
      });

      expect(completedFDA).toMatchObject({
        query: 'SELECT id, name, age FROM public.users ORDER BY id',
        description: 'users dataset',
        status: 'completed',
        progress: 100,
        refreshPolicy: {
          type: 'interval',
          params: {
            refreshInterval: '1 hour',
          },
        },
      });
      expect(completedFDA.fdaId).toBeUndefined();
      expect(completedFDA.service).toBeUndefined();
      expect(completedFDA.servicePath).toBeUndefined();
      expect(completedFDA.initFetch).toBeDefined();
      expect(typeof completedFDA.initFetch).toBe('string');
      expect(completedFDA.lastFetch).toBeDefined();
      expect(typeof completedFDA.lastFetch).toBe('string');

      const initFetchMs = Date.parse(completedFDA.initFetch);
      const lastFetchMs = Date.parse(completedFDA.lastFetch);
      expect(Number.isNaN(initFetchMs)).toBe(false);
      expect(Number.isNaN(lastFetchMs)).toBe(false);
      expect(lastFetchMs).toBeGreaterThanOrEqual(initFetchMs);
    });
  });
}
