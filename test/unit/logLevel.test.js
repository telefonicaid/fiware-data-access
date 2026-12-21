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

import { afterAll, beforeEach, describe, expect, test } from '@jest/globals';
import express from 'express';
import { Writable } from 'node:stream';
import request from 'supertest';
import logger from 'logops';

import logLevelRouter from '../../src/routes/logLevel.js';
import { getLogLevel, setLogLevel } from '../../src/lib/utils/logger.js';

const lines = [];
const originalStream = logger.stream;

function buildApp() {
  const app = express();
  app.use(express.json());
  app.use(logLevelRouter);
  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, next) => {
    res
      .status(err.status || 500)
      .json({ error: err.type, description: err.message });
  });
  return app;
}

describe('log level', () => {
  const app = buildApp();

  beforeEach(() => {
    logger.setStream(
      new Writable({
        write(chunk, encoding, callback) {
          lines.push(chunk.toString());
          callback();
        },
      }),
    );
    logger.setLevel('INFO');
    lines.length = 0;
  });

  afterAll(() => {
    logger.setStream(originalStream);
    logger.setLevel('INFO');
  });

  test('GET /logLevel returns the current level in upper case', async () => {
    logger.setLevel('warn');

    const res = await request(app).get('/logLevel').expect(200);

    expect(res.body).toEqual({ level: 'WARN' });
  });

  test('GET /admin/log reflects changes from both log level endpoints', async () => {
    expect((await request(app).get('/admin/log').expect(200)).body).toEqual({
      level: 'INFO',
    });

    await request(app).put('/admin/log?level=DEBUG').expect(200);
    expect((await request(app).get('/admin/log').expect(200)).body).toEqual({
      level: 'DEBUG',
    });

    await request(app).post('/logLevel').send({ level: 'warn' }).expect(200);
    expect((await request(app).get('/admin/log').expect(200)).body).toEqual({
      level: 'WARN',
    });
  });

  test.each([
    ['debug', 'DEBUG'],
    ['Info', 'INFO'],
    ['WARN', 'WARN'],
    [' error ', 'ERROR'],
  ])(
    'POST /logLevel accepts %j case insensitively',
    async (input, expected) => {
      const res = await request(app)
        .post('/logLevel')
        .send({ level: input })
        .expect(200);

      expect(res.body).toEqual({ level: expected });
      expect(getLogLevel()).toBe(expected);

      const check = await request(app).get('/logLevel').expect(200);
      expect(check.body).toEqual({ level: expected });
    },
  );

  test('the new level applies to later log calls without a restart', async () => {
    logger.debug('hidden before the change');

    await request(app).post('/logLevel').send({ level: 'debug' }).expect(200);
    logger.debug('visible after the change');

    await request(app).post('/logLevel').send({ level: 'error' }).expect(200);
    logger.warn('hidden after raising the level');

    const output = lines.join('');
    expect(output).not.toContain('hidden before the change');
    expect(output).toContain('visible after the change');
    expect(output).not.toContain('hidden after raising the level');
  });

  test('child loggers created after the change use the new level', async () => {
    await request(app).post('/logLevel').send({ level: 'DEBUG' }).expect(200);

    logger.child({ op: 'job' }).debug('child debug line');

    expect(lines.join('')).toContain('child debug line');
  });

  test('logs the change with the previous and the new level', async () => {
    await request(app).post('/logLevel').send({ level: 'debug' }).expect(200);

    expect(lines.join('')).toContain('Log level changed from INFO to DEBUG');
  });

  test.each([
    ['an unknown level', { level: 'VERBOSE' }, '"VERBOSE"'],
    ['FATAL, which is not supported', { level: 'fatal' }, '"fatal"'],
    ['an empty string', { level: '' }, '""'],
    ['a non string value', { level: 3 }, '3'],
    ['a missing level', {}, 'null'],
  ])('POST /logLevel rejects %s with 400', async (_name, body, shown) => {
    const res = await request(app).post('/logLevel').send(body).expect(400);

    expect(res.body.error).toBe('BadRequest');
    expect(res.body.description).toBe(
      `Invalid log level ${shown}. Allowed values (case insensitive): INFO, WARN, ERROR, DEBUG.`,
    );
    expect(getLogLevel()).toBe('INFO');
  });

  test('POST /logLevel without a JSON body is rejected with 400', async () => {
    const res = await request(app).post('/logLevel').expect(400);

    expect(res.body.error).toBe('BadRequest');
    expect(getLogLevel()).toBe('INFO');
  });

  test.each([
    ['DEBUG', 'DEBUG'],
    ['Info', 'INFO'],
    ['warn', 'WARN'],
    [' error ', 'ERROR'],
  ])('PUT /admin/log accepts %j', async (input, expected) => {
    const res = await request(app)
      .put('/admin/log')
      .query({ level: input })
      .expect(200);

    expect(res.body).toEqual({ level: expected });
    expect((await request(app).get('/logLevel').expect(200)).body).toEqual({
      level: expected,
    });
  });

  test('PUT /admin/log changes the effective log level', async () => {
    logger.debug('hidden before PUT');
    await request(app).put('/admin/log?level=DEBUG').expect(200);
    logger.debug('visible after PUT');
    await request(app).put('/admin/log?level=ERROR').expect(200);
    logger.warn('hidden after PUT');

    const output = lines.join('');
    expect(output).not.toContain('hidden before PUT');
    expect(output).toContain('visible after PUT');
    expect(output).not.toContain('hidden after PUT');
  });

  test.each([
    '/admin/log',
    '/admin/log?level=',
    '/admin/log?level=VERBOSE',
    '/admin/log?level=DEBUG&level=ERROR',
  ])('PUT %s rejects invalid or missing levels', async (url) => {
    const res = await request(app).put(url).expect(400);

    expect(res.body.error).toBe('BadRequest');
    expect(getLogLevel()).toBe('INFO');
  });

  test('setLogLevel returns the normalized level', () => {
    expect(setLogLevel('Debug')).toBe('DEBUG');
  });
});
