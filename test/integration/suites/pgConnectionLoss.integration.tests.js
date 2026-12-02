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
import { once } from 'node:events';
import net from 'node:net';

export function registerPgConnectionLossIntegrationTests({
  getBaseUrl,
  getPgHost,
  getPgPort,
  service,
  servicePath,
  visibility,
  httpReq,
  waitUntilFDACompleted,
}) {
  describe('PostgreSQL connection loss', () => {
    const datasourceId = 'unstable-pg';
    const headers = {
      'Fiware-Service': service,
      'Fiware-ServicePath': servicePath,
    };

    async function startPgProxy() {
      const clients = new Set();
      let onCopy;
      const copyStarted = new Promise((resolve) => {
        onCopy = resolve;
      });
      const server = net.createServer((client) => {
        const upstream = net.connect(getPgPort(), getPgHost());
        clients.add(client);
        client.on('data', (chunk) => {
          if (chunk.includes('COPY (')) {
            onCopy();
          }
        });
        client.on('error', () => upstream.destroy());
        client.on('close', () => {
          clients.delete(client);
          upstream.destroy();
        });
        upstream.on('error', () => client.destroy());
        client.pipe(upstream).pipe(client);
      });
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');

      const cutConnections = () =>
        clients.forEach((client) => client.resetAndDestroy());
      return {
        port: server.address().port,
        copyStarted,
        cutConnections,
        async stop() {
          cutConnections();
          server.close();
          await once(server, 'close');
        },
      };
    }

    async function createFDA(id, query) {
      const res = await httpReq({
        method: 'POST',
        url: `${getBaseUrl()}/${visibility}/fdas`,
        headers,
        body: { id, query, datasourceId },
      });
      expect(res.status).toBe(202);
    }

    const waitUntilFDAFinished = (fdaId) =>
      waitUntilFDACompleted({
        baseUrl: getBaseUrl(),
        service,
        fdaId,
        visibility,
        timeout: 20000,
      });

    test('a connection cut during a fetch fails the FDA and the fetcher keeps working', async () => {
      const proxy = await startPgProxy();
      try {
        const datasource = await httpReq({
          method: 'POST',
          url: `${getBaseUrl()}/datasources`,
          headers,
          body: {
            datasourceId,
            type: 'postgres',
            config: {
              username: 'postgres',
              password: 'postgres',
              host: '127.0.0.1',
              port: proxy.port,
              database: service,
            },
          },
        });
        expect(datasource.status).toBe(204);

        await createFDA(
          'fda-conn-cut',
          'SELECT 1 AS id, pg_sleep(30)::text AS s',
        );
        await proxy.copyStarted;
        proxy.cutConnections();

        const cut = await waitUntilFDAFinished('fda-conn-cut');
        expect(cut.status).toBe('failed');
        expect(cut.error).toContain('Error uploading FDA to object storage');

        await createFDA('fda-after-conn-cut', 'SELECT 1 AS id');
        const recovered = await waitUntilFDAFinished('fda-after-conn-cut');
        expect(recovered.status).toBe('completed');
      } finally {
        await proxy.stop();
      }
    });
  });
}
