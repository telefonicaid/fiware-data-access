// Copyright 2025 Telefonica Soluciones de Informatica y Comunicaciones de Espana, S.A.U.
// PROJECT: fiware-data-access
//
// This software and / or computer program has been developed by Telefonica Soluciones
// de Informatica y Comunicaciones de Espana, S.A.U (hereinafter TSOL) and is protected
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
import { FDAError } from '../../src/lib/fdaError.js';

const retrieveDAMock = jest.fn();
const retrieveFDAMock = jest.fn();
const claimFDADownloadMock = jest.fn();
const releaseFDADownloadMock = jest.fn();
const duckCreateMock = jest.fn();
const listObjectsMock = jest.fn();
const loggerMock = {
  debug: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
};

function createDuckContext({ withDisconnect = true } = {}) {
  const fakeReader = {
    getRowObjects: () => [{ value: 'mock-value' }],
  };
  const configConn = {
    run: jest.fn().mockResolvedValue(undefined),
    runAndReadAll: jest.fn().mockResolvedValue(fakeReader),
  };

  if (withDisconnect) {
    configConn.disconnect = jest.fn().mockResolvedValue(undefined);
  }

  const runtimeConn = {
    run: jest.fn().mockResolvedValue(undefined),
    prepare: jest.fn(),
    disconnect: jest.fn().mockResolvedValue(undefined),
  };

  const instance = {
    connect: jest
      .fn()
      .mockResolvedValueOnce(configConn)
      .mockResolvedValue(runtimeConn),
  };

  return { instance, configConn, runtimeConn };
}

const recordAccessMock = jest.fn();

async function loadDbModule({
  retrieveDAResult,
  duckContext,
  duckdbConfig,
} = {}) {
  jest.resetModules();

  retrieveDAMock.mockReset().mockResolvedValue(
    retrieveDAResult ?? {
      query: 'SELECT id WHERE id = $id',
      params: [{ name: 'id', type: 'Number', required: false }],
    },
  );
  retrieveFDAMock.mockReset().mockResolvedValue({});
  claimFDADownloadMock.mockReset().mockResolvedValue(undefined);
  releaseFDADownloadMock.mockReset().mockResolvedValue(undefined);
  duckCreateMock.mockReset();
  listObjectsMock.mockReset().mockResolvedValue([]);
  loggerMock.debug.mockReset();
  loggerMock.info.mockReset();

  const context = duckContext ?? createDuckContext();
  duckCreateMock.mockResolvedValue(context.instance);

  await jest.unstable_mockModule('../../src/lib/utils/mongo.js', () => ({
    retrieveDA: retrieveDAMock,
    retrieveFDA: retrieveFDAMock,
    claimFDADownload: claimFDADownloadMock,
    releaseFDADownload: releaseFDADownloadMock,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/aws.js', () => ({
    getS3Client: () => ({}),
    listObjects: listObjectsMock,
  }));

  await jest.unstable_mockModule('../../src/lib/accessTracker.js', () => ({
    recordAccess: recordAccessMock,
  }));

  await jest.unstable_mockModule('@duckdb/node-api', () => ({
    DuckDBInstance: {
      create: duckCreateMock,
    },
  }));

  await jest.unstable_mockModule('../../src/lib/fdaConfig.js', () => ({
    config: {
      objstg: {
        endpoint: 'minio:9000',
        usr: 'u',
        pass: 'p',
        maxPoolSize: 2,
      },
      duckdb: duckdbConfig,
    },
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    getBasicLogger: () => loggerMock,
  }));

  const mod = await import('../../src/lib/utils/db.js');
  return { ...mod, ...context };
}

describe('db utils', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  test('releaseDBConnection resets and returns connection to pool', async () => {
    const { releaseDBConnection, getDBConnection } = await loadDbModule();

    const pooledConn = {
      run: jest.fn().mockResolvedValue(undefined),
      disconnect: jest.fn().mockResolvedValue(undefined),
    };

    await releaseDBConnection(pooledConn);

    expect(pooledConn.run).toHaveBeenCalledWith('RESET ALL;');

    const reused = await getDBConnection();
    expect(reused).toBe(pooledConn);
  });

  test('releaseDBConnection closes connection when reset fails', async () => {
    const { releaseDBConnection } = await loadDbModule();

    const badConn = {
      run: jest.fn().mockRejectedValue(new Error('reset failed')),
      disconnect: jest.fn().mockResolvedValue(undefined),
    };

    await releaseDBConnection(badConn);

    expect(badConn.disconnect).toHaveBeenCalledTimes(1);
  });

  test('getDBConnection disconnects bootstrap config connection when available', async () => {
    const { getDBConnection, configConn } = await loadDbModule();

    await getDBConnection();

    expect(configConn.disconnect).toHaveBeenCalledTimes(1);
  });

  test('getDBConnection sets the httpfs upload settings globally after loading httpfs', async () => {
    const { getDBConnection, configConn } = await loadDbModule();

    await getDBConnection();

    const statements = configConn.run.mock.calls.map(([sql]) => sql);
    const loadIndex = statements.indexOf('LOAD httpfs;');
    expect(
      statements.indexOf("SET GLOBAL s3_uploader_max_filesize='50GB';"),
    ).toBeGreaterThan(loadIndex);
    expect(
      statements.indexOf("SET GLOBAL partitioned_write_max_open_files='8';"),
    ).toBeGreaterThan(loadIndex);
    expect(configConn.runAndReadAll).toHaveBeenCalledWith(
      expect.stringMatching(
        /'s3_uploader_max_filesize',\s+'partitioned_write_max_open_files'/,
      ),
    );
  });

  test('getDBConnection applies the configured httpfs upload settings', async () => {
    const { getDBConnection, configConn } = await loadDbModule({
      duckdbConfig: {
        s3UploaderMaxFilesize: '100GB',
        partitionedWriteMaxOpenFiles: 16,
      },
    });

    await getDBConnection();

    expect(configConn.run).toHaveBeenCalledWith(
      "SET GLOBAL s3_uploader_max_filesize='100GB';",
    );
    expect(configConn.run).toHaveBeenCalledWith(
      "SET GLOBAL partitioned_write_max_open_files='16';",
    );
  });

  test('runPreparedStatement throws DaNotFound for missing DA', async () => {
    const { runPreparedStatement, runtimeConn } = await loadDbModule({
      retrieveDAResult: {},
    });

    await expect(
      runPreparedStatement(runtimeConn, 'svc', 'fdaA', 'missing', {}, '/sp'),
    ).rejects.toMatchObject({
      status: 404,
      type: 'DaNotFound',
    });

    expect(runtimeConn.prepare).not.toHaveBeenCalled();
  });

  test.each([false, true])(
    'cached query claims once before execution (streaming=%s)',
    async (streaming) => {
      const { runPreparedStatement, runtimeConn } = await loadDbModule();
      const fda = { downloadPolicy: { maxDownloads: 5 } };
      retrieveFDAMock.mockResolvedValue(fda);
      const stmt = {
        bind: jest.fn().mockResolvedValue(undefined),
        run: jest.fn().mockResolvedValue({
          getRowObjectsJson: () => [],
          columnNames: () => [],
          columnTypes: () => [],
        }),
        stream: jest.fn().mockResolvedValue('stream-ref'),
        close: jest.fn().mockResolvedValue(undefined),
      };
      runtimeConn.prepare.mockImplementation(() => {
        expect(claimFDADownloadMock).toHaveBeenCalledTimes(1);
        return Promise.resolve(stmt);
      });

      const result = await runPreparedStatement(
        runtimeConn,
        'svc',
        'fdaA',
        'daA',
        { id: 7 },
        '/sp',
        streaming,
      );

      expect(claimFDADownloadMock).toHaveBeenCalledWith(fda);
      expect(releaseFDADownloadMock).not.toHaveBeenCalled();
      expect(retrieveDAMock).toHaveBeenCalledTimes(1);
      expect(retrieveFDAMock).toHaveBeenCalledTimes(1);
      if (streaming) {
        await result.close();
      }
    },
  );

  test.each([false, true])(
    'cached query does not execute when the quota is exhausted (streaming=%s)',
    async (streaming) => {
      const { runPreparedStatement, runtimeConn } = await loadDbModule();
      const { FDAError: RuntimeFDAError } = await import(
        '../../src/lib/fdaError.js'
      );
      retrieveFDAMock.mockResolvedValue({
        downloadPolicy: { maxDownloads: 5 },
      });
      claimFDADownloadMock.mockRejectedValue(
        new RuntimeFDAError(410, 'DownloadLimitReached', 'exhausted'),
      );

      await expect(
        runPreparedStatement(
          runtimeConn,
          'svc',
          'fdaA',
          'daA',
          { id: 7 },
          '/sp',
          streaming,
        ),
      ).rejects.toMatchObject({ status: 410, type: 'DownloadLimitReached' });

      expect(runtimeConn.prepare).not.toHaveBeenCalled();
      expect(recordAccessMock).not.toHaveBeenCalled();
      expect(releaseFDADownloadMock).not.toHaveBeenCalled();
    },
  );

  test.each([false, true])(
    'cached query gives the download back when execution fails (streaming=%s)',
    async (streaming) => {
      const { runPreparedStatement, runtimeConn } = await loadDbModule();
      const fda = { downloadPolicy: { maxDownloads: 5 } };
      retrieveFDAMock.mockResolvedValue(fda);
      runtimeConn.prepare.mockRejectedValue(new Error('boom'));

      await expect(
        runPreparedStatement(
          runtimeConn,
          'svc',
          'fdaA',
          'daA',
          { id: 7 },
          '/sp',
          streaming,
        ),
      ).rejects.toMatchObject({ status: 500, type: 'DuckDBServerError' });

      expect(claimFDADownloadMock).toHaveBeenCalledTimes(1);
      expect(releaseFDADownloadMock).toHaveBeenCalledTimes(1);
      expect(releaseFDADownloadMock).toHaveBeenCalledWith(fda);
      expect(recordAccessMock).not.toHaveBeenCalled();
    },
  );

  test.each([false, true])(
    'invalid cached query parameters do not consume quota (streaming=%s)',
    async (streaming) => {
      const { runPreparedStatement, runtimeConn } = await loadDbModule();
      retrieveFDAMock.mockResolvedValue({
        downloadPolicy: { maxDownloads: 5 },
      });

      await expect(
        runPreparedStatement(
          runtimeConn,
          'svc',
          'fdaA',
          'daA',
          { id: 'not-a-number' },
          '/sp',
          streaming,
        ),
      ).rejects.toMatchObject({ status: 400, type: 'InvalidQueryParam' });

      expect(claimFDADownloadMock).not.toHaveBeenCalled();
      expect(runtimeConn.prepare).not.toHaveBeenCalled();
    },
  );

  test('runPreparedStatementStream returns close callback that closes statement', async () => {
    const { runPreparedStatementStream, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id WHERE id = $id',
        params: [{ name: 'id', type: 'Number' }],
      },
    });
    retrieveFDAMock.mockReset().mockResolvedValue({});
    const stmt = {
      bind: jest.fn().mockResolvedValue(undefined),
      stream: jest.fn().mockResolvedValue('stream-ref'),
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    const result = await runPreparedStatementStream(
      runtimeConn,
      'svc',
      'fdaA',
      'daA',
      { id: 7 },
      '/sp',
    );

    expect(result.stream).toBe('stream-ref');
    expect(claimFDADownloadMock).not.toHaveBeenCalled();
    expect(recordAccessMock).toHaveBeenCalledWith({
      service: 'svc',
      servicePath: '/sp',
      fdaId: 'fdaA',
      daId: 'daA',
      lastFetch: undefined,
    });
    await result.close();

    expect(stmt.close).toHaveBeenCalledTimes(1);
  });

  test('runPreparedStatement returns 64/128-bit integer columns as exact JSON numbers', async () => {
    const { runPreparedStatement, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id, big_value, total, amount, label',
        params: [],
      },
    });
    retrieveFDAMock.mockReset().mockResolvedValue({});
    const stmt = {
      bind: jest.fn().mockResolvedValue(undefined),
      run: jest.fn().mockResolvedValue({
        getRowObjectsJson: async () => [
          {
            id: 1,
            big_value: '9007199254740993',
            total: '3',
            amount: '12.34',
            label: '42',
          },
          {
            id: 2,
            big_value: null,
            total: '3',
            amount: null,
            label: null,
          },
        ],
        columnNames: () => ['id', 'big_value', 'total', 'amount', 'label'],
        columnTypes: () => [
          'INTEGER',
          'BIGINT',
          'HUGEINT',
          'DECIMAL(10,2)',
          'VARCHAR',
        ],
      }),
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    const rows = await runPreparedStatement(
      runtimeConn,
      'svc',
      'fdaA',
      'daA',
      {},
      '/sp',
    );

    expect(rows[0].total).toBe(3);
    expect(recordAccessMock).toHaveBeenCalledWith({
      service: 'svc',
      servicePath: '/sp',
      fdaId: 'fdaA',
      daId: 'daA',
      lastFetch: undefined,
    });
    expect(JSON.stringify(rows)).toBe(
      '[{"id":1,"big_value":9007199254740993,"total":3,"amount":"12.34","label":"42"},' +
        '{"id":2,"big_value":null,"total":3,"amount":null,"label":null}]',
    );
  });

  test('runPreparedStatementStream closes stmt when bind fails and wraps error', async () => {
    const { runPreparedStatementStream, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id WHERE id = $id',
        params: [{ name: 'id', type: 'Number' }],
      },
    });

    const stmt = {
      bind: jest.fn().mockRejectedValue(new Error('bind fail')),
      close: jest.fn().mockResolvedValue(undefined),
      stream: jest.fn(),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await expect(
      runPreparedStatementStream(
        runtimeConn,
        'svc',
        'fdaA',
        'daA',
        { id: 2 },
        '/sp',
      ),
    ).rejects.toMatchObject({
      status: 500,
      type: 'DuckDBServerError',
    });
  });

  test('runPreparedStatement returns empty rows when schema fallback source also has no files', async () => {
    const { runPreparedStatement, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id WHERE id = $id',
        params: [{ name: 'id', type: 'Number' }],
      },
    });

    retrieveFDAMock.mockResolvedValue({
      schema: [{ name: 'id', type: 'INTEGER' }],
      servicePath: '/sp',
    });

    runtimeConn.prepare
      .mockRejectedValueOnce(new Error('No files found that match the pattern'))
      .mockRejectedValueOnce(
        new Error('No files found that match the pattern'),
      );

    const result = await runPreparedStatement(
      runtimeConn,
      'svc',
      'fdaA',
      'daA',
      { id: 1 },
      '/sp',
    );

    expect(result).toEqual([]);
    expect(runtimeConn.prepare).toHaveBeenCalledTimes(2);
  });

  test('runPreparedStatementStream returns empty stream when schema fallback source has no files', async () => {
    const { runPreparedStatementStream, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id WHERE id = $id',
        params: [{ name: 'id', type: 'Number' }],
      },
    });

    retrieveFDAMock.mockResolvedValue({
      schema: [{ name: 'id', type: 'INTEGER' }],
      servicePath: '/sp',
    });

    runtimeConn.prepare
      .mockRejectedValueOnce(new Error('No files found that match the pattern'))
      .mockRejectedValueOnce(
        new Error('No files found that match the pattern'),
      );

    const result = await runPreparedStatementStream(
      runtimeConn,
      'svc',
      'fdaA',
      'daA',
      { id: 1 },
      '/sp',
    );

    expect(result.stream.columnNames()).toEqual([]);
    await expect(result.stream.fetchChunk()).resolves.toEqual({
      rowCount: 0,
      getRows: expect.any(Function),
    });
    expect(result.close).toEqual(expect.any(Function));
    expect(runtimeConn.prepare).toHaveBeenCalledTimes(2);
  });

  test('runPreparedStatement returns InvalidQueryParam when isTypeOf coercion fails', async () => {
    const { runPreparedStatement, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query: 'SELECT id WHERE id = $id',
        params: [{ name: 'id', type: 'Number', required: true }],
      },
    });

    const stmt = {
      bind: jest.fn().mockResolvedValue(undefined),
      run: jest.fn().mockResolvedValue({
        getRowObjectsJson: () => [],
        columnNames: () => [],
        columnTypes: () => [],
      }),
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await expect(
      runPreparedStatement(
        runtimeConn,
        'svc',
        'fdaA',
        'daA',
        {
          id: 'not-a-number',
        },
        '/sp',
      ),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidQueryParam',
    });
  });

  test('validateDAQuery wraps prepare failures', async () => {
    const { validateDAQuery, runtimeConn } = await loadDbModule();

    runtimeConn.prepare.mockRejectedValueOnce(new Error('syntax error'));

    await expect(
      validateDAQuery(runtimeConn, 'svc', 'fdaA', 'SELECT invalid', '/sp'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDAQuery',
    });
  });

  test('validateDAQuery closes statement in finally block', async () => {
    const { validateDAQuery, runtimeConn } = await loadDbModule();

    const stmt = {
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await validateDAQuery(runtimeConn, 'svc', 'fdaA', 'SELECT id', '/sp');

    expect(stmt.close).toHaveBeenCalledTimes(1);
  });

  test('buildDAQuery rejects invalid user query values', async () => {
    const { buildDAQuery } = await loadDbModule();

    expect(() => buildDAQuery('svc', 'fdaA', null)).toThrow('Invalid DA query');
  });

  test('buildDAQuery rejects queries starting with FROM clause', async () => {
    const { buildDAQuery } = await loadDbModule();

    expect(() =>
      buildDAQuery('svc', 'fdaA', 'FROM read_parquet(...) SELECT *'),
    ).toThrow('DA query must not include FROM clause at start');

    expect(() => buildDAQuery('svc', 'fdaA', '  from   SELECT *')).toThrow(
      'DA query must not include FROM clause at start',
    );
  });

  test('buildDAQuery builds query without partition', async () => {
    const { buildDAQuery } = await loadDbModule();

    const result = buildDAQuery(
      'my-service',
      'fdaA',
      'SELECT * WHERE id = $1',
      false,
      '/servicepath',
    );

    expect(result).toBe(
      "FROM read_parquet('s3://my-service/servicepath/fdaA.parquet') SELECT * WHERE id = $1",
    );
  });

  test('buildDAQuery builds query with partition using wildcard path', async () => {
    const { buildDAQuery } = await loadDbModule();

    const result = buildDAQuery(
      'my-service',
      'fdaA',
      'SELECT * WHERE id = $1',
      true,
      '/servicepath',
    );

    expect(result).toBe(
      "FROM read_parquet('s3://my-service/servicepath/fdaA.parquet/**/*.parquet', union_by_name = true) SELECT * WHERE id = $1",
    );
  });

  test('buildDAQuery normalizes bucket name from service with underscores', async () => {
    const { buildDAQuery } = await loadDbModule();

    const result = buildDAQuery(
      'service_name',
      'fdaA',
      'SELECT * WHERE id = $1',
      false,
      '/servicepath',
    );

    expect(result).toBe(
      "FROM read_parquet('s3://service-name/servicepath/fdaA.parquet') SELECT * WHERE id = $1",
    );
  });

  test('resolveDAParams coerces boolean string values', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({ enabled: 'true', disabled: '0' }, [
      { name: 'enabled', type: 'Boolean' },
      { name: 'disabled', type: 'Boolean' },
    ]);

    expect(resolved).toEqual({ enabled: true, disabled: false });
  });

  test('resolveDAParams coerces boolean aliases 1 and false', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({ on: '1', off: 'false' }, [
      { name: 'on', type: 'Boolean' },
      { name: 'off', type: 'Boolean' },
    ]);

    expect(resolved).toEqual({ on: true, off: false });
  });

  test('resolveDAParams rejects DateTime values that are not strings', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({ when: 123 }, [
        { name: 'when', type: 'DateTime', required: true },
      ]),
    ).toThrow('Param "when" not of valid type (DateTime).');
  });

  test('resolveDAParams rejects malformed URL-encoded DateTime values', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({ when: '%E0%A4%A' }, [
        { name: 'when', type: 'DateTime', required: true },
      ]),
    ).toThrow('Param "when" not of valid type (DateTime).');
  });

  test('resolveDAParams keeps valid DateTime values as Date objects', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({ when: '2025-01-01T00:00:00Z' }, [
      { name: 'when', type: 'DateTime' },
    ]);

    expect(resolved.when).toBeInstanceOf(Date);
    expect(resolved.when.toISOString()).toBe('2025-01-01T00:00:00.000Z');
  });

  test('resolveDAParams applies default Boolean and DateTime preserving typed values', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({}, [
      { name: 'authorized', type: 'Boolean', default: true },
      {
        name: 'timeinstant',
        type: 'DateTime',
        default: '2020-08-17T18:25:28.332Z',
      },
    ]);

    expect(resolved.authorized).toBe(true);
    expect(resolved.timeinstant).toBeInstanceOf(Date);
    expect(resolved.timeinstant.toISOString()).toBe('2020-08-17T18:25:28.332Z');
  });

  test.each(['Number', 'Text', 'Boolean', 'DateTime'])(
    'resolveDAParams applies null default when param is missing for %s',
    async (type) => {
      const { resolveDAParams } = await loadDbModule();

      const resolved = resolveDAParams({}, [
        { name: 'param', type, default: null },
      ]);

      expect(resolved.param).toBeNull();
    },
  );

  test.each(['Number', 'Boolean', 'DateTime'])(
    'resolveDAParams rejects an empty string value for %s',
    async (type) => {
      const { resolveDAParams } = await loadDbModule();

      expect(() =>
        resolveDAParams({ param: '' }, [{ name: 'param', type }]),
      ).toThrow(`Param "param" not of valid type (${type}).`);
    },
  );

  test('resolveDAParams rejects a whitespace-only string value for Number', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({ quantity: '   ' }, [
        { name: 'quantity', type: 'Number' },
      ]),
    ).toThrow('Param "quantity" not of valid type (Number).');
  });

  test.each([
    ['9007199254740993', 9007199254740993n],
    ['-9007199254740993', -9007199254740993n],
    [' 9007199254740993 ', 9007199254740993n],
    ['9007199254740991', 9007199254740991],
    ['42', 42],
    ['1.5', 1.5],
    ['1e20', 1e20],
  ])(
    'resolveDAParams coerces Number value %p to %p without losing integer precision',
    async (input, expected) => {
      const { resolveDAParams } = await loadDbModule();

      const resolved = resolveDAParams({ big_value: input }, [
        { name: 'big_value', type: 'Number' },
      ]);

      expect(resolved.big_value).toBe(expected);
    },
  );

  test('resolveDAParams applies range validation to unsafe integer Number values', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({ big_value: '9007199254740993' }, [
        { name: 'big_value', type: 'Number', range: [0, 100] },
      ]),
    ).toThrow('Param "big_value" not in valid param range [0,100].');
  });

  test('resolveDAParams keeps an empty string value for Text', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({ label: '' }, [
      { name: 'label', type: 'Text' },
    ]);

    expect(resolved).toEqual({ label: '' });
  });

  test('checkParams rejects an empty string default value for Number', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'quantity', type: 'Number', default: '' }]),
    ).toThrow('Default value for param "quantity" not of valid type (Number).');
  });

  test('resolveDAParams uses provided value over a null default', async () => {
    const { resolveDAParams } = await loadDbModule();

    const resolved = resolveDAParams({ quantity: '25' }, [
      { name: 'quantity', type: 'Number', default: null },
    ]);

    expect(resolved.quantity).toBe(25);
  });

  test('resolveDAParams still rejects a missing required param even with default: null', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({}, [
        { name: 'quantity', type: 'Number', required: true, default: null },
      ]),
    ).toThrow('Missing required param "quantity".');
  });

  test('runPreparedStatement normalizes DateTime and Boolean defaults for DuckDB binding', async () => {
    const { runPreparedStatement, runtimeConn } = await loadDbModule({
      retrieveDAResult: {
        query:
          'SELECT id WHERE authorized = $authorized AND timeinstant = $timeinstant',
        params: [
          { name: 'authorized', type: 'Boolean', default: true },
          {
            name: 'timeinstant',
            type: 'DateTime',
            default: '2020-08-17T18:25:28.332Z',
          },
        ],
      },
    });

    const stmt = {
      bind: jest.fn().mockResolvedValue(undefined),
      run: jest.fn().mockResolvedValue({
        getRowObjectsJson: () => [],
        columnNames: () => [],
        columnTypes: () => [],
      }),
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await runPreparedStatement(runtimeConn, 'svc', 'fdaA', 'daA', {}, '/sp');

    expect(stmt.bind).toHaveBeenCalledWith({
      authorized: 1,
      timeinstant: '2020-08-17T18:25:28.332Z',
    });
  });

  test('validateDAQuery includes non-Error values in message text', async () => {
    const { validateDAQuery, runtimeConn } = await loadDbModule();

    runtimeConn.prepare.mockRejectedValueOnce('parse failed');

    await expect(
      validateDAQuery(runtimeConn, 'svc', 'fdaA', 'SELECT invalid', '/sp'),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidDAQuery',
      message: 'DA query is not compatible with FDA fdaA: parse failed',
    });
  });

  test('validateDAQuery validates against stored schema when available', async () => {
    const { validateDAQuery, runtimeConn } = await loadDbModule();

    retrieveFDAMock.mockResolvedValue({
      schema: [{ name: 'id', type: 'INTEGER' }],
    });

    const stmt = {
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await validateDAQuery(runtimeConn, 'svc', 'fdaA', 'SELECT id', '/sp');

    expect(runtimeConn.prepare).toHaveBeenCalledWith(
      'FROM (SELECT CAST(NULL AS INTEGER) AS "id" LIMIT 0) AS fda_schema SELECT id',
    );
    expect(stmt.close).toHaveBeenCalledTimes(1);
  });

  test('validateDAQuery treats columns with an unknown type as text', async () => {
    const { validateDAQuery, runtimeConn } = await loadDbModule();

    // A schemaless FDA knows its columns but not their types until its first fetch
    retrieveFDAMock.mockResolvedValue({
      schema: [
        { name: 'device', type: null },
        { name: 'reading', type: null },
      ],
    });

    const stmt = {
      close: jest.fn().mockResolvedValue(undefined),
    };
    runtimeConn.prepare.mockResolvedValueOnce(stmt);

    await validateDAQuery(runtimeConn, 'svc', 'fdaA', 'SELECT device', '/sp');

    expect(runtimeConn.prepare).toHaveBeenCalledWith(
      'FROM (SELECT CAST(NULL AS VARCHAR) AS "device", CAST(NULL AS VARCHAR) AS "reading" LIMIT 0) AS fda_schema SELECT device',
    );
    expect(stmt.close).toHaveBeenCalledTimes(1);
  });

  test('resolveDAParams throws for unknown parameter types', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(() =>
      resolveDAParams({ custom: 'x' }, [
        { name: 'custom', type: 'UnknownType', required: true },
      ]),
    ).toThrow(
      expect.objectContaining({
        status: 400,
        type: 'InvalidQueryParam',
        message: 'Invalid type value in params.',
      }),
    );
  });

  test('checkParams does nothing when params is null or undefined', async () => {
    const { checkParams } = await loadDbModule();

    expect(checkParams(null)).toBeNull();
    expect(checkParams(undefined)).toBeUndefined();
  });

  test('checkParams accepts param missing type', async () => {
    const { checkParams } = await loadDbModule();

    expect(checkParams([{ name: 'id' }])).toEqual([{ name: 'id' }]);
  });

  test('checkParams throws FDAError for invalid type value', async () => {
    const { checkParams } = await loadDbModule();

    expect(() => checkParams([{ name: 'id', type: 'InvalidType' }])).toThrow(
      'Invalid value in type key.',
    );
  });

  test('checkParams validates range: both values must be numbers', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'id', type: 'Number', range: ['1', 10] }]),
    ).toThrow('Both values of range param should be of type number');
  });

  test('checkParams validates range: first number must be smaller than second', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'id', type: 'Number', range: [10, 5] }]),
    ).toThrow('First value of range should be smaller than second value.');
  });

  test('checkParams validates range: cannot have more than 2 values', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'id', type: 'Number', range: [1, 5, 10] }]),
    ).toThrow('Range cant have more than two values.');
  });

  test('checkParams validates range: must be an array', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'id', type: 'Number', range: '1,10' }]),
    ).toThrow('Range must be an array.');
  });

  test.each(['Boolean', 'Text'])(
    'checkParams rejects range for %s params',
    async (type) => {
      const { checkParams } = await loadDbModule();

      expect(() => checkParams([{ name: 'p', type, range: [1, 10] }])).toThrow(
        'Range is only allowed for Number and DateTime params.',
      );
    },
  );

  test('checkParams accepts DateTime range with ISO 8601 bounds', async () => {
    const { checkParams } = await loadDbModule();

    const range = ['2024-01-01T00:00:00Z', '2024-12-31T23:59:59.999+01:00'];

    expect(checkParams([{ name: 'start', type: 'DateTime', range }])).toEqual([
      { name: 'start', type: 'DateTime', range },
    ]);
  });

  test.each([
    [[0, 10]],
    [['2024-01-01', '2024-12-31']],
    [['2024-01-01T00:00:00Z', 'notADate']],
    [['2024-01-01T00:00:00Z']],
  ])(
    'checkParams rejects DateTime range with invalid bounds %j',
    async (range) => {
      const { checkParams } = await loadDbModule();

      expect(() =>
        checkParams([{ name: 'start', type: 'DateTime', range }]),
      ).toThrow(
        'Both values of range param should be ISO 8601 DateTime strings, "now" or "<amount> <unit> ago".',
      );
    },
  );

  test('checkParams compares DateTime range bounds as instants', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([
        {
          name: 'start',
          type: 'DateTime',
          range: ['2024-12-31T00:00:00Z', '2024-01-01T00:00:00Z'],
        },
      ]),
    ).toThrow('First value of range should be smaller than second value.');

    expect(() =>
      checkParams([
        {
          name: 'start',
          type: 'DateTime',
          range: ['2024-01-01T00:30:00+01:00', '2024-01-01T00:00:00Z'],
        },
      ]),
    ).not.toThrow();
  });

  test('checkParams validates DateTime default against DateTime range', async () => {
    const { checkParams } = await loadDbModule();
    const range = ['2024-01-01T00:00:00Z', '2024-12-31T23:59:59Z'];

    expect(
      checkParams([
        {
          name: 'start',
          type: 'DateTime',
          default: '2024-06-01T12:00:00+02:00',
          range,
        },
      ]),
    ).toEqual([
      {
        name: 'start',
        type: 'DateTime',
        default: '2024-06-01T10:00:00.000Z',
        range,
      },
    ]);

    expect(() =>
      checkParams([
        {
          name: 'start',
          type: 'DateTime',
          default: '2025-01-01T00:00:00Z',
          range,
        },
      ]),
    ).toThrow(
      'Default value for param "start" not in valid param range [2024-01-01T00:00:00Z,2024-12-31T23:59:59Z].',
    );
  });

  test.each([
    '2024-01-01T00:00:00Z',
    '2024-06-15T08:30:00.123Z',
    '2025-01-01T00:59:59+01:00',
  ])(
    'resolveDAParams accepts DateTime value %s inside the range',
    async (value) => {
      const { resolveDAParams } = await loadDbModule();

      const resolved = resolveDAParams({ start: value }, [
        {
          name: 'start',
          type: 'DateTime',
          range: ['2024-01-01T00:00:00Z', '2024-12-31T23:59:59Z'],
        },
      ]);

      expect(resolved.start).toEqual(new Date(value));
    },
  );

  test.each(['2023-12-31T23:59:59Z', '2025-01-01T00:00:00Z'])(
    'resolveDAParams rejects DateTime value %s outside the range',
    async (value) => {
      const { resolveDAParams } = await loadDbModule();

      expect(() =>
        resolveDAParams({ start: value }, [
          {
            name: 'start',
            type: 'DateTime',
            range: ['2024-01-01T00:00:00Z', '2024-12-31T23:59:59Z'],
          },
        ]),
      ).toThrow(
        'Param "start" not in valid param range [2024-01-01T00:00:00Z,2024-12-31T23:59:59Z].',
      );
    },
  );

  describe('DateTime range periods', () => {
    const NOW = '2026-03-31T10:00:00.000Z';
    const RELATIVE_BOUNDS_ERROR =
      'Both values of range param should be ISO 8601 DateTime strings, "now" or "<amount> <unit> ago".';
    const spanParams = [
      { name: 'from', type: 'DateTime' },
      { name: 'to', type: 'DateTime' },
    ];
    const spanTimeRange = { start: 'from', finish: 'to', maxSpan: '1 month' };

    async function loadDbModuleAtNow() {
      const module = await loadDbModule();
      jest.useFakeTimers({ now: new Date(NOW) });
      return module;
    }

    afterEach(() => {
      jest.useRealTimers();
    });

    test.each([
      [['1 year ago', 'now']],
      [['2024-01-01T00:00:00Z', 'now']],
      [['3 months ago', '1 day ago']],
      [[' 2 weeks ago ', '2026-12-31T00:00:00Z']],
      [['now', '1 year ago']],
    ])('checkParams accepts DateTime range %j', async (range) => {
      const { checkParams } = await loadDbModuleAtNow();

      expect(checkParams([{ name: 'start', type: 'DateTime', range }])).toEqual(
        [{ name: 'start', type: 'DateTime', range }],
      );
    });

    test.each([
      [['1 fortnight ago', 'now']],
      [['tomorrow', 'now']],
      [['-1 day ago', 'now']],
      [['0 days ago', 'now']],
      [['1 day', 'now']],
      [['1 day from now', 'now']],
      [['NOW', '2026-01-01T00:00:00Z']],
    ])('checkParams rejects DateTime range %j', async (range) => {
      const { checkParams } = await loadDbModuleAtNow();

      expect(() =>
        checkParams([{ name: 'start', type: 'DateTime', range }]),
      ).toThrow(RELATIVE_BOUNDS_ERROR);
    });

    test('checkParams rejects relative bounds in Number ranges', async () => {
      const { checkParams } = await loadDbModuleAtNow();

      expect(() =>
        checkParams([
          { name: 'limit', type: 'Number', range: ['1 day ago', 'now'] },
        ]),
      ).toThrow('Both values of range param should be of type number');
    });

    test('a default outside a relative range is accepted on create and rejected on request', async () => {
      const { checkParams, resolveDAParams } = await loadDbModuleAtNow();
      const params = checkParams([
        {
          name: 'start',
          type: 'DateTime',
          default: '2020-01-01T00:00:00Z',
          range: ['1 year ago', 'now'],
        },
      ]);

      expect(() => resolveDAParams({}, params)).toThrow(
        'Param "start" not in valid param range [1 year ago,now].',
      );
    });

    test('rechecks a DateTime default against the current relative range', async () => {
      const { checkParams, resolveDAParams } = await loadDbModuleAtNow();
      const params = checkParams([
        {
          name: 'start',
          type: 'DateTime',
          default: '2026-03-30T12:00:00Z',
          range: ['1 day ago', 'now'],
        },
      ]);

      expect(resolveDAParams({}, params)).toEqual({
        start: new Date('2026-03-30T12:00:00Z'),
      });

      jest.setSystemTime(new Date('2026-04-02T00:00:00Z'));

      expect(() => resolveDAParams({}, params)).toThrow(
        'not in valid param range',
      );
    });

    test.each([
      ['2025-12-31T10:00:00Z', true],
      ['2025-12-31T09:59:59Z', false],
      ['2026-03-30T10:00:00Z', true],
      ['2026-03-30T10:00:01Z', false],
    ])(
      'resolveDAParams with range ["3 months ago", "1 day ago"] checks %s',
      async (value, inside) => {
        const { resolveDAParams } = await loadDbModuleAtNow();
        const params = [
          {
            name: 'start',
            type: 'DateTime',
            range: ['3 months ago', '1 day ago'],
          },
        ];

        if (inside) {
          expect(resolveDAParams({ start: value }, params)).toEqual({
            start: new Date(value),
          });
        } else {
          expect(() => resolveDAParams({ start: value }, params)).toThrow(
            'not in valid param range',
          );
        }
      },
    );

    test.each([
      ['2026-02-28T10:00:00.000Z', true],
      ['2026-02-28T09:59:59.999Z', false],
      ['2026-03-31T10:00:00.000Z', true],
      ['2026-03-31T12:00:01+02:00', false],
    ])(
      'resolveDAParams with range ["1 month ago", "now"] checks %s',
      async (value, inside) => {
        const { resolveDAParams } = await loadDbModuleAtNow();
        const params = [
          { name: 'start', type: 'DateTime', range: ['1 month ago', 'now'] },
        ];

        if (inside) {
          expect(resolveDAParams({ start: value }, params)).toEqual({
            start: new Date(value),
          });
        } else {
          expect(() => resolveDAParams({ start: value }, params)).toThrow(
            'Param "start" not in valid param range [1 month ago,now].',
          );
        }
      },
    );

    test('resolveDAParams resolves relative bounds with the current time', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();
      const params = [
        { name: 'start', type: 'DateTime', range: ['1 day ago', 'now'] },
      ];

      expect(() =>
        resolveDAParams({ start: '2026-03-30T12:00:00Z' }, params),
      ).not.toThrow();

      jest.setSystemTime(new Date('2026-04-02T00:00:00Z'));

      expect(() =>
        resolveDAParams({ start: '2026-03-30T12:00:00Z' }, params),
      ).toThrow('not in valid param range');
    });

    test('now advances between requests', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();
      const params = [
        { name: 'start', type: 'DateTime', range: ['1 day ago', 'now'] },
      ];
      const value = '2026-03-31T11:00:00Z';

      expect(() => resolveDAParams({ start: value }, params)).toThrow(
        'not in valid param range',
      );

      jest.setSystemTime(new Date('2026-03-31T12:00:00Z'));

      expect(resolveDAParams({ start: value }, params)).toEqual({
        start: new Date(value),
      });
    });

    test('checkTimeRange keeps a valid maxSpan', async () => {
      const { checkTimeRange } = await loadDbModuleAtNow();

      expect(checkTimeRange(spanTimeRange, spanParams)).toEqual(spanTimeRange);
    });

    test.each([['3 fortnights'], ['0 days'], [''], [3]])(
      'checkTimeRange rejects maxSpan %j',
      async (maxSpan) => {
        const { checkTimeRange } = await loadDbModuleAtNow();

        expect(() =>
          checkTimeRange({ start: 'from', finish: 'to', maxSpan }, spanParams),
        ).toThrow('timeRange.maxSpan must be a period such as "3 months"');
      },
    );

    test.each([[{ start: 'from' }], [{ finish: 'to' }]])(
      'checkTimeRange requires start and finish with maxSpan (%j)',
      async (bounds) => {
        const { checkTimeRange } = await loadDbModuleAtNow();

        expect(() =>
          checkTimeRange({ ...bounds, maxSpan: '1 month' }, spanParams),
        ).toThrow('timeRange.maxSpan requires both "start" and "finish".');
      },
    );

    test('checkTimeRange requires a start or finish besides maxSpan', async () => {
      const { checkTimeRange } = await loadDbModuleAtNow();

      expect(() => checkTimeRange({ maxSpan: '1 month' }, spanParams)).toThrow(
        'timeRange must include "start", "finish" or both.',
      );
    });

    test('checkTimeRange requires DateTime params with maxSpan', async () => {
      const { checkTimeRange } = await loadDbModuleAtNow();

      expect(() =>
        checkTimeRange(spanTimeRange, [
          { name: 'from', type: 'DateTime' },
          { name: 'to' },
        ]),
      ).toThrow(
        'timeRange.maxSpan requires params "from" and "to" to be of type DateTime.',
      );
    });

    test.each([
      ['2026-01-31T00:00:00Z', '2026-02-28T00:00:00Z'],
      ['2026-01-15T00:00:00Z', '2026-01-15T00:00:00Z'],
      ['2026-01-15T00:00:00Z', '2026-02-15T01:00:00+01:00'],
    ])(
      'resolveDAParams accepts from=%s to=%s within maxSpan',
      async (from, to) => {
        const { resolveDAParams } = await loadDbModuleAtNow();

        expect(
          resolveDAParams({ from, to }, spanParams, spanTimeRange),
        ).toEqual({ from: new Date(from), to: new Date(to) });
      },
    );

    test('resolveDAParams rejects a window wider than maxSpan', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();

      expect(() =>
        resolveDAParams(
          { from: '2026-01-31T00:00:00Z', to: '2026-02-28T00:00:00.001Z' },
          spanParams,
          spanTimeRange,
        ),
      ).toThrow(
        'Params "from" and "to" span more than timeRange.maxSpan (1 month).',
      );
    });

    test('resolveDAParams rejects finish before start with maxSpan', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();

      expect(() =>
        resolveDAParams(
          { from: '2026-02-01T00:00:00Z', to: '2026-01-31T23:59:59Z' },
          spanParams,
          spanTimeRange,
        ),
      ).toThrow('Param "to" must not be before param "from".');
    });

    test('resolveDAParams takes a missing finish as now without binding it', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();

      expect(
        resolveDAParams(
          { from: '2026-03-01T00:00:00Z' },
          spanParams,
          spanTimeRange,
        ),
      ).toEqual({ from: new Date('2026-03-01T00:00:00Z') });

      expect(() =>
        resolveDAParams(
          { from: '2026-02-01T00:00:00Z' },
          spanParams,
          spanTimeRange,
        ),
      ).toThrow('span more than timeRange.maxSpan');
    });

    test.each([
      [{}, spanParams],
      [
        {},
        [
          { name: 'from', type: 'DateTime', default: null },
          { name: 'to', type: 'DateTime' },
        ],
      ],
    ])(
      'resolveDAParams requires start with maxSpan',
      async (values, params) => {
        const { resolveDAParams } = await loadDbModuleAtNow();

        expect(() =>
          resolveDAParams(
            { ...values, to: '2026-03-01T00:00:00Z' },
            params,
            spanTimeRange,
          ),
        ).toThrow(
          expect.objectContaining({
            status: 400,
            type: 'InvalidQueryParam',
            message: 'Param "from" is required by timeRange.maxSpan.',
          }),
        );
      },
    );

    test('resolveDAParams does not check the span without maxSpan', async () => {
      const { resolveDAParams } = await loadDbModuleAtNow();

      expect(() =>
        resolveDAParams(
          { from: '2026-02-01T00:00:00Z', to: '2020-01-01T00:00:00Z' },
          spanParams,
          { start: 'from', finish: 'to' },
        ),
      ).not.toThrow();
    });
  });

  test('checkParams validates enum: values must be strings or numbers', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([
        { name: 'status', type: 'Text', enum: ['active', true, 'inactive'] },
      ]),
    ).toThrow('Values of enum param should be strings or numbers');
  });

  test('checkParams accepts valid param with valid type', async () => {
    const { checkParams } = await loadDbModule();

    expect(checkParams([{ name: 'id', type: 'Number' }])).toEqual([
      { name: 'id', type: 'Number' },
    ]);
  });

  test('checkParams accepts valid param with range', async () => {
    const { checkParams } = await loadDbModule();

    expect(
      checkParams([{ name: 'limit', type: 'Number', range: [1, 100] }]),
    ).toEqual([{ name: 'limit', type: 'Number', range: [1, 100] }]);
  });

  test('checkParams accepts valid param with enum', async () => {
    const { checkParams } = await loadDbModule();

    expect(
      checkParams([
        { name: 'status', type: 'Text', enum: ['active', 'inactive', 1, 2] },
      ]),
    ).toEqual([
      { name: 'status', type: 'Text', enum: ['active', 'inactive', 1, 2] },
    ]);
  });

  test('checkParams accepts multiple valid params', async () => {
    const { checkParams } = await loadDbModule();

    expect(
      checkParams([
        { name: 'id', type: 'Number', required: true },
        { name: 'status', type: 'Text', enum: ['active', 'inactive'] },
        { name: 'limit', type: 'Number', range: [1, 100] },
      ]),
    ).toEqual([
      { name: 'id', type: 'Number', required: true },
      { name: 'status', type: 'Text', enum: ['active', 'inactive'] },
      { name: 'limit', type: 'Number', range: [1, 100] },
    ]);
  });

  test('checkParams coerces and canonicalizes defaults for storage', async () => {
    const { checkParams } = await loadDbModule();

    const result = checkParams([
      { name: 'enabled', type: 'Boolean', default: '1' },
      {
        name: 'when',
        type: 'DateTime',
        default: '2020-08-17T18:25:28.332Z',
      },
    ]);

    expect(result).toEqual([
      { name: 'enabled', type: 'Boolean', default: true },
      {
        name: 'when',
        type: 'DateTime',
        default: '2020-08-17T18:25:28.332Z',
      },
    ]);
  });

  test('checkParams accepts Date object default for DateTime and stores ISO string', async () => {
    const { checkParams } = await loadDbModule();

    const result = checkParams([
      {
        name: 'when',
        type: 'DateTime',
        default: new Date('2020-08-17T18:25:28.332Z'),
      },
    ]);

    expect(result[0].default).toBe('2020-08-17T18:25:28.332Z');
  });

  test('checkParams rejects incompatible default type', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([{ name: 'enabled', type: 'Boolean', default: 'notBool' }]),
    ).toThrow('Default value for param "enabled" not of valid type (Boolean).');
  });

  test('checkParams rejects default outside declared range', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([
        {
          name: 'minAge',
          type: 'Number',
          default: 10,
          range: [20, 50],
        },
      ]),
    ).toThrow(
      'Default value for param "minAge" not in valid param range [20,50].',
    );
  });

  test('checkParams rejects default not present in enum', async () => {
    const { checkParams } = await loadDbModule();

    expect(() =>
      checkParams([
        {
          name: 'name',
          type: 'Text',
          default: 'bob',
          enum: ['ana', 'carlos'],
        },
      ]),
    ).toThrow('Default value for param "name" not in param enum [ana,carlos].');
  });

  test('checkParams accepts default: null for Number without coercing it to 0', async () => {
    const { checkParams } = await loadDbModule();

    const result = checkParams([
      { name: 'quantity', type: 'Number', default: null },
    ]);

    expect(result[0].default).toBeNull();
  });

  test.each(['Text', 'Boolean', 'DateTime'])(
    'checkParams accepts default: null for %s',
    async (type) => {
      const { checkParams } = await loadDbModule();

      const result = checkParams([{ name: 'param', type, default: null }]);

      expect(result[0].default).toBeNull();
    },
  );

  test('checkParams skips range validation of default when default is null', async () => {
    const { checkParams } = await loadDbModule();

    const result = checkParams([
      { name: 'minAge', type: 'Number', default: null, range: [20, 50] },
    ]);

    expect(result[0].default).toBeNull();
  });

  test('checkParams skips enum validation of default when default is null', async () => {
    const { checkParams } = await loadDbModule();

    const result = checkParams([
      {
        name: 'name',
        type: 'Text',
        default: null,
        enum: ['ana', 'carlos'],
      },
    ]);

    expect(result[0].default).toBeNull();
  });

  test('resolveDAParams uses type coercion and throws on invalid value (isTypeOf path)', async () => {
    const { resolveDAParams } = await loadDbModule();

    expect(
      resolveDAParams({ id: '42' }, [{ name: 'id', type: 'Number' }]),
    ).toEqual({ id: 42 });

    expect(() =>
      resolveDAParams({ id: 'notanumber' }, [{ name: 'id', type: 'Number' }]),
    ).toThrow('Param "id" not of valid type (Number).');
  });

  test('extractDate parses year, month and week partitions and returns null for invalid paths', async () => {
    const { extractDate } = await loadDbModule();

    expect(extractDate('bucket/fda/year=2026/month=7/day=3')).toEqual(
      new Date('2026-07-03T00:00:00.000Z'),
    );
    expect(extractDate('bucket/fda/year=2026/month=7')).toEqual(
      new Date('2026-07-01T00:00:00.000Z'),
    );
    expect(extractDate('bucket/fda/year=2026/week=2026-02')).toEqual(
      new Date('2026-01-08T00:00:00.000Z'),
    );
    expect(extractDate('bucket/fda/no-partition')).toBeNull();
  });

  test('toParquet builds copy SQL with no partition', async () => {
    const { toParquet } = await loadDbModule();
    const conn = { run: jest.fn().mockResolvedValue(undefined) };

    await toParquet(
      conn,
      'test-bucket/source',
      'test-bucket/target',
      'ts',
      'none',
      false,
    );

    expect(conn.run).toHaveBeenCalledTimes(1);
    const sql = conn.run.mock.calls[0][0];
    expect(sql).toContain(
      "FROM read_csv_auto('s3://test-bucket/source', delim = ',', quote = '\"', escape = '\"')",
    );
    expect(sql).toContain("TO 's3://test-bucket/target'");
    expect(sql).toContain('FORMAT PARQUET');
    expect(sql).not.toContain('PARTITION_BY');
    expect(sql).not.toContain('ORDER BY');
  });

  test('toParquet reports a DuckDB bucket quota failure as StorageQuotaExceeded', async () => {
    const { toParquet } = await loadDbModule();
    const conn = {
      run: jest
        .fn()
        .mockRejectedValue(
          new Error(
            'HTTP Error: Unable to connect to URL s3://test-bucket/target: Bad Request (HTTP code 400)\n\nXMinioAdminBucketQuotaExceeded: Bucket quota exceeded',
          ),
        ),
    };

    await expect(
      toParquet(conn, 'test-bucket/source', 'test-bucket/target', 'ts', 'none'),
    ).rejects.toMatchObject({
      status: 507,
      type: 'StorageQuotaExceeded',
      message: expect.stringContaining('"test-bucket"'),
    });
  });

  test('toParquet calls getPartitionConf path for day partition and includes partition by clause', async () => {
    const { toParquet } = await loadDbModule();
    const conn = { run: jest.fn().mockResolvedValue(undefined) };

    await toParquet(
      conn,
      'test-bucket/source',
      'test-bucket/target',
      'timestamp',
      'day',
      true,
    );

    const sql = conn.run.mock.calls[0][0];
    expect(sql).toContain('year(timestamp::TIMESTAMP) as year');
    expect(sql).toContain('PARTITION_BY (year, month, day)');
    expect(sql).toContain('COMPRESSION ZSTD');
  });

  test('toParquet sorts partitioned exports by the time column', async () => {
    const { toParquet } = await loadDbModule();
    const conn = { run: jest.fn().mockResolvedValue(undefined) };

    await toParquet(
      conn,
      'test-bucket/source',
      'test-bucket/target',
      'timestamp',
      'week',
      false,
    );

    const sql = conn.run.mock.calls[0][0];
    expect(sql).toMatch(
      /AS fda_source ORDER BY timestamp::TIMESTAMP\)\s+TO 's3:\/\/test-bucket\/target'/,
    );
  });

  test('toParquet does not sort partitioned exports when FDA_DUCKDB_SORT_PARTITIONED_EXPORTS is false', async () => {
    const { toParquet } = await loadDbModule({
      duckdbConfig: { sortPartitionedExports: false },
    });
    const conn = { run: jest.fn().mockResolvedValue(undefined) };

    await toParquet(
      conn,
      'test-bucket/source',
      'test-bucket/target',
      'timestamp',
      'day',
      false,
    );

    const sql = conn.run.mock.calls[0][0];
    expect(sql).toContain('PARTITION_BY (year, month, day)');
    expect(sql).not.toContain('ORDER BY');
  });

  test('toParquet throws PartitionError when partitionType requires timeColumn but missing', async () => {
    const { toParquet } = await loadDbModule();
    const conn = { run: jest.fn().mockResolvedValue(undefined) };

    await expect(
      toParquet(conn, 'a', 'b', undefined, 'day', false),
    ).rejects.toThrow('Missing timeColumn value.');
  });

  test('toParquet maps DuckDB conversion errors to InvalidTimeColumn', async () => {
    const { toParquet } = await loadDbModule();
    const conn = {
      run: jest
        .fn()
        .mockRejectedValue(
          new Error(
            'Conversion Error: Unimplemented type for cast (DOUBLE -> TIMESTAMP) when casting from source column reading\n\nLINE 2:       year(reading::TIMESTAMP) as year,\n                          ^',
          ),
        ),
    };

    await expect(
      toParquet(conn, 'a', 'b', 'reading', 'day', false),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidTimeColumn',
      message: 'Column "reading" cannot be interpreted as a timestamp.',
    });
  });

  test('toParquet rethrows existing FDAError values unchanged', async () => {
    const { toParquet } = await loadDbModule();
    const conn = {
      run: jest.fn(),
    };

    const expectedError = new FDAError(503, 'UploadError', 'boom');
    conn.run.mockRejectedValueOnce(expectedError);

    await expect(
      toParquet(conn, 'a', 'b', 'ts', 'none', false),
    ).rejects.toEqual(expectedError);
  });

  test('toParquet throws InvalidTimeColumn when DuckDB conversion error occurs', async () => {
    const { toParquet } = await loadDbModule();
    const conn = {
      run: jest.fn(),
    };

    const conversionError = new Error(
      'Conversion Error: Unimplemented type for cast (DOUBLE -> TIMESTAMP) when casting from source column reading',
    );
    conn.run.mockRejectedValueOnce(conversionError);

    await expect(
      toParquet(conn, 'source', 'target', 'reading', 'day', false),
    ).rejects.toMatchObject({
      status: 400,
      type: 'InvalidTimeColumn',
      message: 'Column "reading" cannot be interpreted as a timestamp.',
    });

    expect(conn.run).toHaveBeenCalled();
  });

  describe('refreshIntervalPartitionCheck', () => {
    test('accepts calendar cron intervals matching their partition size', async () => {
      const { refreshIntervalPartitionCheck } = await loadDbModule();

      // These used to depend on the day the FDA was created: a monthly cron measured
      // from September spans 31 days plus the hour gained by the October DST change,
      // which exceeded the 31-day month partition and rejected a valid FDA.
      expect(refreshIntervalPartitionCheck('0 0 1 * *', 'month')).toBe(true);
      expect(refreshIntervalPartitionCheck('0 0 * * 0', 'week')).toBe(true);
      expect(refreshIntervalPartitionCheck('0 0 * * *', 'day')).toBe(true);
      expect(refreshIntervalPartitionCheck('0 0 1 1 *', 'year')).toBe(true);
    });

    test('rejects cron intervals longer than their partition size', async () => {
      const { refreshIntervalPartitionCheck } = await loadDbModule();

      expect(refreshIntervalPartitionCheck('0 0 1 * *', 'week')).toBe(false);
      expect(refreshIntervalPartitionCheck('0 0 * * 0', 'day')).toBe(false);
      expect(refreshIntervalPartitionCheck('0 0 1 1 *', 'month')).toBe(false);
    });

    test('keeps accepting human-readable intervals and skips unpartitioned FDAs', async () => {
      const { refreshIntervalPartitionCheck } = await loadDbModule();

      expect(refreshIntervalPartitionCheck('1 hour', 'day')).toBe(true);
      expect(refreshIntervalPartitionCheck('2 days', 'day')).toBe(false);
      expect(refreshIntervalPartitionCheck('1 year', 'none')).toBe(true);
      expect(refreshIntervalPartitionCheck('not an interval', 'day')).toBe(
        false,
      );
    });
  });

  describe('partition pruning', () => {
    const prunedDA = {
      query: 'SELECT id WHERE ts >= $start AND ts <= $finish',
      params: [
        { name: 'start', default: null },
        { name: 'finish', default: null },
      ],
      timeRange: { start: 'start', finish: 'finish' },
    };
    const keys = [
      'sp/fdaA.parquet/year=2025/month=5/day=20/data_0.parquet',
      'sp/fdaA.parquet/year=2025/month=6/day=1/data_0.parquet',
      'sp/fdaA.parquet/year=2025/month=6/day=2/data_0.parquet',
      'sp/fdaA.parquet/year=2025/month=7/day=15/data_0.parquet',
    ];

    function createStmt() {
      return {
        bind: jest.fn().mockResolvedValue(undefined),
        run: jest.fn().mockResolvedValue({
          getRowObjectsJson: async () => [],
          columnNames: () => [],
          columnTypes: () => [],
        }),
        close: jest.fn().mockResolvedValue(undefined),
      };
    }

    async function runWith({ da = prunedDA, fda, params }) {
      const { runPreparedStatement, runtimeConn } = await loadDbModule({
        retrieveDAResult: da,
      });
      retrieveFDAMock.mockReset().mockResolvedValue(fda);
      listObjectsMock.mockResolvedValue(keys);
      runtimeConn.prepare.mockResolvedValue(createStmt());

      await runPreparedStatement(
        runtimeConn,
        'svc',
        'fdaA',
        'daA',
        params,
        '/sp',
      );

      return runtimeConn.prepare.mock.calls[0][0];
    }

    test('reads only the partitions overlapping the requested range', async () => {
      const query = await runWith({
        fda: { objStgConf: { partition: 'day' }, servicePath: '/sp' },
        params: {
          start: '2025-06-01T00:00:00Z',
          finish: '2025-06-02T00:00:00Z',
        },
      });

      expect(listObjectsMock).toHaveBeenCalledWith(
        {},
        'svc',
        'sp/fdaA.parquet/',
      );
      expect(query).toBe(
        "FROM read_parquet(['s3://svc/sp/fdaA.parquet/year=2025/month=6/day=1/data_0.parquet', " +
          "'s3://svc/sp/fdaA.parquet/year=2025/month=6/day=2/data_0.parquet'], " +
          'hive_partitioning = true, union_by_name = true) ' +
          'SELECT id WHERE ts >= $start AND ts <= $finish',
      );
    });

    test('uses the stored schema when no partition overlaps the range', async () => {
      const query = await runWith({
        fda: {
          objStgConf: { partition: 'day' },
          servicePath: '/sp',
          schema: [{ name: 'id', type: 'INTEGER' }],
        },
        params: { start: '2030-01-01T00:00:00Z' },
      });

      expect(query).toBe(
        'FROM (SELECT CAST(NULL AS INTEGER) AS "id" LIMIT 0) AS fda_schema ' +
          'SELECT id WHERE ts >= $start AND ts <= $finish',
      );
    });

    test('reads every partition when the range is not provided', async () => {
      const query = await runWith({
        fda: { objStgConf: { partition: 'day' }, servicePath: '/sp' },
        params: {},
      });

      expect(listObjectsMock).not.toHaveBeenCalled();
      expect(query).toContain(
        "read_parquet('s3://svc/sp/fdaA.parquet/**/*.parquet', union_by_name = true)",
      );
    });

    test('reads every partition when the DA declares no timeRange', async () => {
      const query = await runWith({
        da: { query: prunedDA.query, params: prunedDA.params },
        fda: { objStgConf: { partition: 'day' }, servicePath: '/sp' },
        params: { start: '2025-06-01T00:00:00Z' },
      });

      expect(listObjectsMock).not.toHaveBeenCalled();
      expect(query).toContain('**/*.parquet');
    });

    test('ignores timeRange in non-partitioned FDAs', async () => {
      const query = await runWith({
        fda: { servicePath: '/sp' },
        params: { start: '2025-06-01T00:00:00Z' },
      });

      expect(listObjectsMock).not.toHaveBeenCalled();
      expect(query).toContain("read_parquet('s3://svc/sp/fdaA.parquet')");
    });

    test('checkTimeRange validates the declared params', async () => {
      const { checkTimeRange } = await loadDbModule();
      const params = [{ name: 'from' }, { name: 'to' }];

      expect(checkTimeRange(undefined, params)).toBeUndefined();
      expect(checkTimeRange({ start: 'from', finish: 'to' }, params)).toEqual({
        start: 'from',
        finish: 'to',
      });
      expect(checkTimeRange({ finish: 'to' }, params)).toEqual({
        finish: 'to',
      });

      for (const invalid of [
        'from',
        [],
        {},
        { begin: 'from' },
        { start: 'missing' },
        { start: 1 },
      ]) {
        expect(() => checkTimeRange(invalid, params)).toThrow(
          expect.objectContaining({ status: 400, type: 'InvalidParam' }),
        );
      }
    });
  });

  describe('DuckDB memory snapshot', () => {
    function mockMemoryQueries(conn, { limit = '953.6 MiB', rows = [] } = {}) {
      const tagRows = rows.length
        ? rows
        : [
            {
              tag: 'BASE_TABLE',
              memory_usage_bytes: 0n,
              temporary_storage_bytes: 0n,
            },
          ];
      conn.runAndReadAll = jest.fn(async () => ({
        getRowObjects: () =>
          tagRows.map((row) => ({ ...row, limit_value: limit })),
      }));
    }

    test('getDuckDBMemorySnapshot returns null without creating the instance', async () => {
      const { getDuckDBMemorySnapshot } = await loadDbModule();

      await expect(getDuckDBMemorySnapshot()).resolves.toBeNull();
      expect(duckCreateMock).not.toHaveBeenCalled();
    });

    test('getDuckDBMemorySnapshot maps limit, usage and temp storage once DuckDB is ready', async () => {
      const context = createDuckContext();
      const { getDBConnection, releaseDBConnection, getDuckDBMemorySnapshot } =
        await loadDbModule({ duckContext: context });

      mockMemoryQueries(context.runtimeConn, {
        rows: [
          {
            tag: 'COLUMN_DATA',
            memory_usage_bytes: 1000n,
            temporary_storage_bytes: 0n,
          },
          {
            tag: 'EXTENSION',
            memory_usage_bytes: 0n,
            temporary_storage_bytes: 0n,
          },
          {
            tag: 'ALLOCATOR',
            memory_usage_bytes: 500n,
            temporary_storage_bytes: 200n,
          },
        ],
      });

      const conn = await getDBConnection();
      await releaseDBConnection(conn);

      await expect(getDuckDBMemorySnapshot()).resolves.toEqual({
        limitBytes: Math.round(953.6 * 1024 ** 2),
        usedBytes: 1500,
        tempBytes: 200,
        byTag: { COLUMN_DATA: 1000, ALLOCATOR: 500 },
      });
    });

    test('getDuckDBMemorySnapshot serves repeated calls from the TTL cache', async () => {
      const context = createDuckContext();
      const { getDBConnection, releaseDBConnection, getDuckDBMemorySnapshot } =
        await loadDbModule({ duckContext: context });

      mockMemoryQueries(context.runtimeConn, { rows: [] });
      const conn = await getDBConnection();
      await releaseDBConnection(conn);

      await getDuckDBMemorySnapshot();
      const queriesAfterFirstCall =
        context.runtimeConn.runAndReadAll.mock.calls.length;
      await getDuckDBMemorySnapshot();

      expect(context.runtimeConn.runAndReadAll.mock.calls.length).toBe(
        queriesAfterFirstCall,
      );
    });

    test('getDuckDBMemorySnapshot returns null when the memory query fails', async () => {
      const context = createDuckContext();
      const { getDBConnection, releaseDBConnection, getDuckDBMemorySnapshot } =
        await loadDbModule({ duckContext: context });

      context.runtimeConn.runAndReadAll = jest
        .fn()
        .mockRejectedValue(new Error('boom'));
      const conn = await getDBConnection();
      await releaseDBConnection(conn);

      await expect(getDuckDBMemorySnapshot()).resolves.toBeNull();
    });

    test('formatDuckDBMemory flattens the snapshot as text and keeps the five largest tags', async () => {
      const { formatDuckDBMemory } = await loadDbModule();

      expect(formatDuckDBMemory(null)).toEqual({});
      expect(
        formatDuckDBMemory({
          limitBytes: 10,
          usedBytes: 0,
          tempBytes: 3,
          byTag: { A: 1, B: 2, C: 3, D: 4, E: 5, F: 6 },
        }),
      ).toEqual({
        duckdbLimitBytes: '10',
        duckdbUsedBytes: '0',
        duckdbTempBytes: '3',
        duckdbTopTags: '[F=6, E=5, D=4, C=3, B=2]',
      });
      expect(
        formatDuckDBMemory({
          limitBytes: null,
          usedBytes: 0,
          tempBytes: 0,
          byTag: {},
        }),
      ).toEqual({
        duckdbLimitBytes: undefined,
        duckdbUsedBytes: '0',
        duckdbTempBytes: '0',
        duckdbTopTags: '[]',
      });
    });

    test('copyQueryToParquet dumps every DuckDB memory tag at info before the COPY', async () => {
      const { copyQueryToParquet } = await loadDbModule();
      const conn = { run: jest.fn().mockResolvedValue(undefined) };
      mockMemoryQueries(conn, {
        rows: [
          {
            tag: 'EXTENSION',
            memory_usage_bytes: 100n,
            temporary_storage_bytes: 0n,
          },
          {
            tag: 'COLUMN_DATA',
            memory_usage_bytes: 300n,
            temporary_storage_bytes: 50n,
          },
        ],
      });

      await copyQueryToParquet(
        conn,
        'SELECT 1',
        'test-bucket/target',
        'ts',
        'none',
        false,
      );

      expect(loggerMock.info).toHaveBeenCalledTimes(1);
      expect(loggerMock.info).toHaveBeenCalledWith(
        {
          resultPath: 'test-bucket/target',
          duckdbLimitBytes: String(Math.round(953.6 * 1024 ** 2)),
          duckdbUsedBytes: '400',
          duckdbTempBytes: '50',
          duckdbTags: '[COLUMN_DATA=300, EXTENSION=100]',
        },
        'DuckDB memory before Parquet export',
      );
      expect(
        Math.max(...conn.runAndReadAll.mock.invocationCallOrder),
      ).toBeLessThan(conn.run.mock.invocationCallOrder[0]);
    });

    test.each([
      ['61.0 MiB', '63963136'],
      ['1.5GB', '1500000000'],
      ['512 bytes', '512'],
      ['unknown', undefined],
    ])(
      'the memory limit %s is reported as %p bytes',
      async (limit, expected) => {
        const { copyQueryToParquet } = await loadDbModule();
        const conn = { run: jest.fn().mockResolvedValue(undefined) };
        mockMemoryQueries(conn, { limit, rows: [] });

        await copyQueryToParquet(conn, 'SELECT 1', 'b/t', 'ts', 'none', false);

        expect(loggerMock.info).toHaveBeenCalledWith(
          expect.objectContaining({
            duckdbLimitBytes: expected,
            duckdbTags: '[]',
          }),
          'DuckDB memory before Parquet export',
        );
      },
    );

    test('copyQueryToParquet still runs the COPY when the memory dump fails', async () => {
      const { copyQueryToParquet } = await loadDbModule();
      const conn = {
        run: jest.fn().mockResolvedValue(undefined),
        runAndReadAll: jest.fn().mockRejectedValue(new Error('boom')),
      };

      await copyQueryToParquet(
        conn,
        'SELECT 1',
        'test-bucket/target',
        'ts',
        'none',
        false,
      );

      expect(conn.run).toHaveBeenCalledTimes(1);
      expect(loggerMock.debug).toHaveBeenCalledWith(
        expect.objectContaining({ err: expect.any(Error) }),
        'Could not dump DuckDB memory',
      );
    });

    describe('memory peak during the COPY', () => {
      async function loadWithSampledUsage(usage, duckdbConfig) {
        const context = createDuckContext();
        const mod = await loadDbModule({ duckContext: context, duckdbConfig });
        context.runtimeConn.runAndReadAll = jest.fn(async () => {
          const next = usage.shift() ?? 0n;
          if (next instanceof Error) {
            throw next;
          }
          return {
            getRowObjects: () => [
              {
                tag: 'EXTENSION',
                memory_usage_bytes: next,
                temporary_storage_bytes: 10n,
                limit_value: '1.0 KiB',
              },
            ],
          };
        });
        const pooled = await mod.getDBConnection();
        await mod.releaseDBConnection(pooled);
        return mod;
      }

      test('logs at info the highest usage sampled during a successful COPY', async () => {
        const { copyQueryToParquet } = await loadWithSampledUsage([
          100n,
          900n,
          400n,
        ]);
        const conn = {
          run: jest.fn(
            () => new Promise((resolve) => setTimeout(resolve, 700)),
          ),
        };

        await copyQueryToParquet(conn, 'SELECT 1', 'b/t', 'ts', 'none', false);

        expect(loggerMock.info).toHaveBeenCalledWith(
          {
            resultPath: 'b/t',
            duckdbSamples: expect.any(String),
            duckdbFailedSamples: '0',
            duckdbLimitBytes: '1024',
            duckdbPeakUsedBytes: '900',
            duckdbPeakTempBytes: '10',
            duckdbPeakTags: '[EXTENSION=900]',
          },
          'DuckDB memory peak during Parquet export',
        );
      });

      test('keeps sampling after a sample fails and reports the failed samples', async () => {
        const { copyQueryToParquet } = await loadWithSampledUsage([
          new Error('Out of Memory Error: failed to allocate data'),
          600n,
        ]);
        const conn = {
          run: jest.fn(
            () => new Promise((resolve) => setTimeout(resolve, 450)),
          ),
        };

        await copyQueryToParquet(conn, 'SELECT 1', 'b/t', 'ts', 'none', false);

        expect(loggerMock.info).toHaveBeenCalledWith(
          expect.objectContaining({
            duckdbFailedSamples: '1',
            duckdbPeakUsedBytes: '600',
          }),
          'DuckDB memory peak during Parquet export',
        );
      });

      test('does not sample when FDA_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS is 0', async () => {
        const { copyQueryToParquet } = await loadWithSampledUsage([900n], {
          memorySampleIntervalMs: 0,
        });
        const conn = {
          run: jest.fn(
            () => new Promise((resolve) => setTimeout(resolve, 300)),
          ),
        };

        await copyQueryToParquet(conn, 'SELECT 1', 'b/t', 'ts', 'none', false);

        expect(loggerMock.info).not.toHaveBeenCalledWith(
          expect.anything(),
          'DuckDB memory peak during Parquet export',
        );
      });

      test('logs the peak as a warning and rethrows when the COPY fails', async () => {
        const { copyQueryToParquet } = await loadWithSampledUsage([700n]);
        const oom = new Error('Out of Memory Error: could not allocate block');
        const conn = {
          run: jest.fn(
            () =>
              new Promise((_, reject) => setTimeout(() => reject(oom), 300)),
          ),
        };

        await expect(
          copyQueryToParquet(conn, 'SELECT 1', 'b/t', 'ts', 'none', false),
        ).rejects.toBe(oom);

        expect(loggerMock.warn).toHaveBeenCalledWith(
          expect.objectContaining({
            resultPath: 'b/t',
            duckdbPeakUsedBytes: '700',
            duckdbPeakTags: '[EXTENSION=700]',
          }),
          'DuckDB memory peak during failed Parquet export',
        );
      });
    });
  });
});
