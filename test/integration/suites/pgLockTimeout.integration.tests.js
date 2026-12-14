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
import pg from 'pg';

const { Client } = pg;

export function registerPgLockTimeoutIntegrationTests({
  getBaseUrl,
  getPgHost,
  getPgPort,
  service,
  visibility,
  httpReq,
  waitUntilFDACompleted,
}) {
  describe('PostgreSQL lock timeout', () => {
    const headers = { 'Fiware-Service': service };

    function connectPg() {
      const client = new Client({
        host: getPgHost(),
        port: getPgPort(),
        user: 'postgres',
        password: 'postgres',
        database: service,
      });
      return client.connect().then(() => client);
    }

    const waitUntilFDAFinished = (fdaId) =>
      waitUntilFDACompleted({
        baseUrl: getBaseUrl(),
        service,
        fdaId,
        visibility,
        timeout: 20000,
      });

    const refreshFDA = (fdaId) =>
      httpReq({
        method: 'PUT',
        url: `${getBaseUrl()}/${visibility}/fdas/${fdaId}`,
        headers,
      });

    async function withLockedTable(fdaIds, run) {
      const admin = await connectPg();
      const locker = await connectPg();
      const lockTable = async () => {
        await locker.query('BEGIN');
        await locker.query(
          'LOCK TABLE public.lock_target IN ACCESS EXCLUSIVE MODE',
        );
      };
      const unlockTable = () => locker.query('ROLLBACK');
      try {
        await admin.query('DROP TABLE IF EXISTS public.lock_target');
        await admin.query('CREATE TABLE public.lock_target (id int)');
        await admin.query('INSERT INTO public.lock_target VALUES (1)');
        await run({ lockTable, unlockTable });
      } finally {
        await unlockTable().catch(() => {});
        await locker.end();
        for (const fdaId of fdaIds) {
          await httpReq({
            method: 'DELETE',
            url: `${getBaseUrl()}/${visibility}/fdas/${fdaId}`,
            headers,
          });
        }
        await admin.query('DROP TABLE IF EXISTS public.lock_target');
        await admin.end();
      }
    }

    async function createFDA(body) {
      const created = await httpReq({
        method: 'POST',
        url: `${getBaseUrl()}/${visibility}/fdas`,
        headers,
        body: { query: 'SELECT id FROM public.lock_target', ...body },
      });
      expect(created.status).toBe(202);
      expect((await waitUntilFDAFinished(body.id)).status).toBe('completed');
    }

    test('a fetch waiting for a table lock fails and the next refresh completes', async () => {
      const fdaId = 'fda-lock-timeout';
      await withLockedTable([fdaId], async ({ lockTable, unlockTable }) => {
        await createFDA({ id: fdaId, validationMode: 'unchecked' });

        await lockTable();
        expect((await refreshFDA(fdaId)).status).toBe(202);
        const blocked = await waitUntilFDAFinished(fdaId);
        expect(blocked.status).toBe('failed');
        expect(blocked.error).toContain('lock timeout');

        await unlockTable();
        expect((await refreshFDA(fdaId)).status).toBe(202);
        expect((await waitUntilFDAFinished(fdaId)).status).toBe('completed');
      });
    });

    test('a refresh request whose validation waits for a table lock is answered instead of hanging', async () => {
      const fdaId = 'fda-lock-timeout-strict';
      await withLockedTable([fdaId], async ({ lockTable }) => {
        await createFDA({ id: fdaId });

        await lockTable();
        const refused = await refreshFDA(fdaId);
        expect(refused.status).toBe(400);
        expect(refused.json.description).toContain('lock timeout');
      });
    });
  });
}
