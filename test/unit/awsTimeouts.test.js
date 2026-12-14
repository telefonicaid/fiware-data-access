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
import http from 'node:http';
import net from 'node:net';
import { once } from 'node:events';

jest.setTimeout(20000);

const SOCKET_TIMEOUT_MS = 300;

process.env.FDA_OBJSTG_CONNECTION_TIMEOUT_MS = '1000';
process.env.FDA_OBJSTG_SOCKET_TIMEOUT_MS = String(SOCKET_TIMEOUT_MS);

const { getS3Client, destroyS3Client, getObjectBuffer, moveObject } =
  await import('../../src/lib/utils/aws.js');

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return `http://127.0.0.1:${server.address().port}`;
}

async function close(server, sockets) {
  sockets.forEach((socket) => socket.destroy());
  server.close();
  await once(server, 'close');
}

describe('object storage timeouts', () => {
  let silentServer;
  const silentSockets = new Set();
  let silentEndpoint;

  beforeAll(async () => {
    silentServer = net.createServer((socket) => {
      silentSockets.add(socket);
      socket.on('close', () => silentSockets.delete(socket));
    });
    silentEndpoint = await listen(silentServer);
  });

  afterEach(async () => {
    await destroyS3Client();
  });

  afterAll(async () => {
    await close(silentServer, silentSockets);
  });

  test('a read from an object storage that accepts the connection and never answers fails', async () => {
    const s3Client = getS3Client(silentEndpoint, 'user', 'pass');
    const startedAt = Date.now();

    await expect(
      getObjectBuffer(s3Client, 'bucket', 'key.parquet'),
    ).rejects.toMatchObject({
      type: 'S3ServerError',
      message: expect.stringContaining('of inactivity'),
    });
    expect(Date.now() - startedAt).toBeLessThan(10000);
  });

  test('a copy on an object storage that never answers fails', async () => {
    const s3Client = getS3Client(silentEndpoint, 'user', 'pass');

    await expect(
      moveObject(s3Client, 'bucket', 'bucket/tmp/key.parquet', 'key.parquet'),
    ).rejects.toMatchObject({
      type: 'S3ServerError',
      message: expect.stringContaining('of inactivity'),
    });
  });

  test('a slow read that keeps sending data completes', async () => {
    const chunks = 8;
    const chunkIntervalMs = SOCKET_TIMEOUT_MS / 3;
    const sockets = new Set();
    const slowServer = http.createServer((req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/octet-stream' });
      let sent = 0;
      const timer = setInterval(() => {
        res.write('x');
        sent += 1;
        if (sent === chunks) {
          clearInterval(timer);
          res.end();
        }
      }, chunkIntervalMs);
    });
    slowServer.on('connection', (socket) => sockets.add(socket));
    const endpoint = await listen(slowServer);

    try {
      const s3Client = getS3Client(endpoint, 'user', 'pass');
      const startedAt = Date.now();

      const body = await getObjectBuffer(s3Client, 'bucket', 'key.parquet');

      expect(body.toString()).toBe('x'.repeat(chunks));
      expect(Date.now() - startedAt).toBeGreaterThan(SOCKET_TIMEOUT_MS);
    } finally {
      await close(slowServer, sockets);
    }
  });

  test('a read that sends the headers and part of the body and then stops without closing fails', async () => {
    const sockets = new Set();
    const stalledServer = http.createServer((req, res) => {
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Length': '1024',
      });
      res.write('x'.repeat(100));
    });
    stalledServer.on('connection', (socket) => sockets.add(socket));
    const endpoint = await listen(stalledServer);

    try {
      const s3Client = getS3Client(endpoint, 'user', 'pass');
      const startedAt = Date.now();

      await expect(
        getObjectBuffer(s3Client, 'bucket', 'key.parquet'),
      ).rejects.toMatchObject({ type: 'S3ServerError' });
      expect(Date.now() - startedAt).toBeLessThan(10000);
    } finally {
      await close(stalledServer, sockets);
    }
  });
});
