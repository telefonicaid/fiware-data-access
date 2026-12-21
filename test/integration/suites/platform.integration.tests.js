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

export function registerPlatformIntegrationTests({ getAppPort, httpReq }) {
  describe('Platform', () => {
    test('GET /health returns UP status', async () => {
      const appPort = getAppPort();
      const res = await httpReq({
        method: 'GET',
        url: `http://127.0.0.1:${appPort}/health`,
      });

      expect(res.status).toBe(200);
      expect(res.json.status).toBe('UP');
      expect(typeof res.json.uptimeSeconds).toBe('number');
    });

    test('GET /metrics returns text-format telemetry', async () => {
      const appPort = getAppPort();
      const res = await httpReq({
        method: 'GET',
        url: `http://127.0.0.1:${appPort}/metrics`,
      });

      expect(res.status).toBe(200);
      expect(res.headers['content-type']).toContain('text/plain');
      expect(res.headers['content-type']).toContain('version=0.0.4');
      expect(res.headers['content-type']).toContain('charset=utf-8');
      expect(res.text).toContain('# TYPE fda_up gauge');
      expect(res.text).toContain('# EOF');
    });

    test('GET and POST /logLevel read and change the log level at runtime', async () => {
      const url = `http://127.0.0.1:${getAppPort()}/logLevel`;

      const initial = await httpReq({ method: 'GET', url });
      expect(initial.status).toBe(200);
      expect(['INFO', 'WARN', 'ERROR', 'DEBUG']).toContain(initial.json.level);

      try {
        const changed = await httpReq({
          method: 'POST',
          url,
          body: { level: 'debug' },
        });
        expect(changed.status).toBe(200);
        expect(changed.json).toEqual({ level: 'DEBUG' });

        const check = await httpReq({ method: 'GET', url });
        expect(check.json).toEqual({ level: 'DEBUG' });

        const invalid = await httpReq({
          method: 'POST',
          url,
          body: { level: 'verbose' },
        });
        expect(invalid.status).toBe(400);
        expect(invalid.json.error).toBe('BadRequest');

        const unchanged = await httpReq({ method: 'GET', url });
        expect(unchanged.json).toEqual({ level: 'DEBUG' });
      } finally {
        await httpReq({
          method: 'POST',
          url,
          body: { level: initial.json.level },
        });
      }
    });

    test('GET and PUT /admin/log read and change the log level', async () => {
      const base = `http://127.0.0.1:${getAppPort()}`;
      const initial = await httpReq({ method: 'GET', url: `${base}/logLevel` });
      expect(initial.status).toBe(200);
      const initialAdmin = await httpReq({
        method: 'GET',
        url: `${base}/admin/log`,
      });
      expect(initialAdmin.status).toBe(200);
      expect(initialAdmin.json).toEqual(initial.json);

      try {
        const changed = await httpReq({
          method: 'PUT',
          url: `${base}/admin/log?level=DEBUG`,
        });
        expect(changed.status).toBe(200);
        expect(changed.json).toEqual({ level: 'DEBUG' });

        const check = await httpReq({ method: 'GET', url: `${base}/logLevel` });
        expect(check.json).toEqual({ level: 'DEBUG' });
        const adminCheck = await httpReq({
          method: 'GET',
          url: `${base}/admin/log`,
        });
        expect(adminCheck.status).toBe(200);
        expect(adminCheck.json).toEqual({ level: 'DEBUG' });

        for (const suffix of ['', '?level=verbose']) {
          const invalid = await httpReq({
            method: 'PUT',
            url: `${base}/admin/log${suffix}`,
          });
          expect(invalid.status).toBe(400);
          expect(invalid.json.error).toBe('BadRequest');
        }

        const unchanged = await httpReq({
          method: 'GET',
          url: `${base}/logLevel`,
        });
        expect(unchanged.json).toEqual({ level: 'DEBUG' });
      } finally {
        await httpReq({
          method: 'POST',
          url: `${base}/logLevel`,
          body: { level: initial.json.level },
        });
      }
    });
  });
}
