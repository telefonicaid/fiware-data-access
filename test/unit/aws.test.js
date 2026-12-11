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

import { beforeEach, describe, expect, jest, test } from '@jest/globals';

const loggerMock = {
  debug: jest.fn(),
  info: jest.fn(),
  error: jest.fn(),
};

const s3ClientCtorMock = jest.fn();
const createBucketCommandCtorMock = jest.fn(
  function createBucketCommand(input) {
    this.input = input;
  },
);
const deleteObjectCommandCtorMock = jest.fn(
  function deleteObjectCommand(input) {
    this.input = input;
  },
);
const headBucketCommandCtorMock = jest.fn(function headBucketCommand(input) {
  this.input = input;
});
const CopyObjectCommandCtorMock = jest.fn(function copyObjectCommand(input) {
  this.input = input;
});
const DeleteObjectsCommandCtorMock = jest.fn(
  function deleteObjectsCommand(input) {
    this.input = input;
  },
);
const GetObjectCommandCtorMock = jest.fn(function getObjectCommand(input) {
  this.input = input;
});
const ListObjectsV2CommandCtorMock = jest.fn(
  function listObjectsV2Command(input) {
    this.input = input;
  },
);
const uploadCtorMock = jest.fn();

let currentS3Client;

async function loadAwsModule() {
  jest.resetModules();

  loggerMock.debug.mockClear();
  loggerMock.info.mockClear();
  loggerMock.error.mockClear();
  s3ClientCtorMock.mockClear();
  createBucketCommandCtorMock.mockClear();
  deleteObjectCommandCtorMock.mockClear();
  headBucketCommandCtorMock.mockClear();
  uploadCtorMock.mockClear();

  currentS3Client = {
    send: jest.fn(),
    destroy: jest.fn().mockResolvedValue(undefined),
  };

  s3ClientCtorMock.mockImplementation(() => currentS3Client);

  await jest.unstable_mockModule('@aws-sdk/client-s3', () => ({
    S3Client: s3ClientCtorMock,
    CreateBucketCommand: createBucketCommandCtorMock,
    DeleteObjectCommand: deleteObjectCommandCtorMock,
    HeadBucketCommand: headBucketCommandCtorMock,
    CopyObjectCommand: CopyObjectCommandCtorMock,
    DeleteObjectsCommand: DeleteObjectsCommandCtorMock,
    GetObjectCommand: GetObjectCommandCtorMock,
    ListObjectsV2Command: ListObjectsV2CommandCtorMock,
  }));

  await jest.unstable_mockModule('@aws-sdk/lib-storage', () => ({
    Upload: uploadCtorMock,
  }));

  await jest.unstable_mockModule('../../src/lib/utils/logger.js', () => ({
    getBasicLogger: () => loggerMock,
  }));

  return import('../../src/lib/utils/aws.js');
}

describe('aws utils', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  test('getS3Client sets the connection and inactivity timeouts from config', async () => {
    const { getS3Client } = await loadAwsModule();
    const { config } = await import('../../src/lib/fdaConfig.js');

    getS3Client('http://minio:9000', 'user', 'pass');

    expect(s3ClientCtorMock).toHaveBeenCalledWith(
      expect.objectContaining({
        requestHandler: {
          connectionTimeout: config.objstg.connectionTimeoutMs,
          socketTimeout: config.objstg.socketTimeoutMs,
        },
      }),
    );
  });

  test('destroyS3Client calls destroy method on S3 client', async () => {
    const { getS3Client, destroyS3Client } = await loadAwsModule();

    await getS3Client('test-config');

    await destroyS3Client();

    expect(currentS3Client.destroy).toHaveBeenCalledTimes(1);
  });

  test('dropFile wraps delete errors with FDAError', async () => {
    const { dropFile } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(new Error('delete exploded'));

    await expect(
      dropFile(currentS3Client, 'bucket-a', 'file-a'),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ServerError',
    });
  });

  test('dropFile ignores missing object errors', async () => {
    const { dropFile } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      Object.assign(new Error('missing'), {
        name: 'NoSuchKey',
        $metadata: { httpStatusCode: 404 },
      }),
    );

    await expect(
      dropFile(currentS3Client, 'bucket-a', 'file-a'),
    ).resolves.toBeUndefined();
  });

  test('getObjectBuffer returns the content of the object', async () => {
    const { getObjectBuffer } = await loadAwsModule();

    currentS3Client.send.mockResolvedValueOnce({
      Body: {
        transformToByteArray: jest
          .fn()
          .mockResolvedValue(new TextEncoder().encode('id,value\n1,10\n')),
      },
    });

    const content = await getObjectBuffer(
      currentS3Client,
      'bucket-a',
      'tmp/sp/fda.upload/file.csv',
    );

    expect(Buffer.isBuffer(content)).toBe(true);
    expect(content.toString()).toBe('id,value\n1,10\n');
    expect(GetObjectCommandCtorMock).toHaveBeenCalledWith({
      Bucket: 'bucket-a',
      Key: 'tmp/sp/fda.upload/file.csv',
    });
  });

  test('getObjectBuffer reports a missing object as S3ObjectNotFound', async () => {
    const { getObjectBuffer } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      Object.assign(new Error('missing'), {
        name: 'NoSuchKey',
        $metadata: { httpStatusCode: 404 },
      }),
    );

    await expect(
      getObjectBuffer(currentS3Client, 'bucket-a', 'file-a'),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ObjectNotFound',
      message: 'File file-a not found in bucket bucket-a',
    });
  });

  test('getObjectBuffer wraps other read errors with FDAError', async () => {
    const { getObjectBuffer } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(new Error('read exploded'));

    await expect(
      getObjectBuffer(currentS3Client, 'bucket-a', 'file-a'),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ServerError',
    });
  });

  test('dropFiles wraps delete errors with FDAError', async () => {
    const { dropFiles } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      new Error('delete files exploded'),
    );

    await expect(
      dropFiles(currentS3Client, 'bucket-a', ['file-a']),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ServerError',
    });
  });

  test('dropFiles is a no-op for an empty object list', async () => {
    const { dropFiles } = await loadAwsModule();

    await expect(
      dropFiles(currentS3Client, 'bucket-a', []),
    ).resolves.toBeUndefined();

    expect(currentS3Client.send).not.toHaveBeenCalled();
  });

  test('moveObject wraps aws moving object errors with FDAError', async () => {
    const { moveObject } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      new Error('move object exploded'),
    );

    await expect(
      moveObject(currentS3Client, 'bucket-a', 'file-a', 'bucket-b', 'file-b'),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ServerError',
    });
  });

  test('moveObject reports a MinIO bucket quota failure as StorageQuotaExceeded', async () => {
    const { moveObject } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      Object.assign(new Error('Bucket quota exceeded'), {
        Code: 'XMinioAdminBucketQuotaExceeded',
      }),
    );

    await expect(
      moveObject(currentS3Client, 'bucket-a', 'bucket-a/file-a', 'file-b'),
    ).rejects.toMatchObject({
      status: 507,
      type: 'StorageQuotaExceeded',
    });
  });

  test('listObjects wraps aws listing objects errors with FDAError', async () => {
    const { listObjects } = await loadAwsModule();

    currentS3Client.send.mockRejectedValueOnce(
      new Error('list objects exploded'),
    );

    await expect(
      listObjects(currentS3Client, 'bucket-a'),
    ).rejects.toMatchObject({
      status: 500,
      type: 'S3ServerError',
    });
  });

  test('listObjects returns empty list as default', async () => {
    const { listObjects } = await loadAwsModule();

    currentS3Client.send.mockResolvedValueOnce({ Contents: undefined });

    const result = await listObjects(currentS3Client, 'bucket-a');

    expect(result).toEqual([]);
  });

  test('listObjects follows continuation tokens until the listing is complete', async () => {
    const { listObjects } = await loadAwsModule();

    currentS3Client.send
      .mockResolvedValueOnce({
        Contents: [{ Key: 'a', Size: 1 }],
        IsTruncated: true,
        NextContinuationToken: 'token-1',
      })
      .mockResolvedValueOnce({
        Contents: [{ Key: 'b', Size: 2 }],
        IsTruncated: false,
      });

    const result = await listObjects(currentS3Client, 'bucket-a', 'prefix');

    expect(result).toEqual(['a', 'b']);
    expect(currentS3Client.send).toHaveBeenCalledTimes(2);
    expect(currentS3Client.send.mock.calls[0][0].input).toEqual({
      Bucket: 'bucket-a',
      Prefix: 'prefix',
      ContinuationToken: undefined,
    });
    expect(currentS3Client.send.mock.calls[1][0].input).toEqual({
      Bucket: 'bucket-a',
      Prefix: 'prefix',
      ContinuationToken: 'token-1',
    });
  });

  test('listObjectsWithSize returns key and size of every object', async () => {
    const { listObjectsWithSize } = await loadAwsModule();
    currentS3Client.send.mockResolvedValueOnce({
      Contents: [{ Key: 'a', Size: 10 }, { Key: 'b' }],
      IsTruncated: false,
    });
    const result = await listObjectsWithSize(currentS3Client, 'bucket-a', 'p');
    expect(result).toEqual([
      { key: 'a', size: 10 },
      { key: 'b', size: 0 },
    ]);
  });

  test('dropFiles deletes in batches of 1000 keys', async () => {
    const { dropFiles } = await loadAwsModule();
    const keys = Array.from({ length: 2500 }, (_, index) => `key-${index}`);

    currentS3Client.send.mockResolvedValue({});

    await dropFiles(currentS3Client, 'bucket-a', keys);

    const batchSizes = currentS3Client.send.mock.calls.map(
      ([command]) => command.input.Delete.Objects.length,
    );
    expect(batchSizes).toEqual([1000, 1000, 500]);
  });

  test('createBucket logs when bucket already exists', async () => {
    const { createBucket } = await loadAwsModule();

    currentS3Client.send.mockResolvedValueOnce({});

    await createBucket(currentS3Client, 'existing-bucket');

    expect(headBucketCommandCtorMock).toHaveBeenCalledWith({
      Bucket: 'existing-bucket',
    });
    expect(loggerMock.info).toHaveBeenCalledWith(
      'Bucket "existing-bucket" already exists.',
    );
  });

  test('createBucket creates bucket when HeadBucket returns 404', async () => {
    const { createBucket } = await loadAwsModule();

    currentS3Client.send
      .mockRejectedValueOnce({ $metadata: { httpStatusCode: 404 } })
      .mockResolvedValueOnce({});

    await createBucket(currentS3Client, 'new-bucket');

    expect(createBucketCommandCtorMock).toHaveBeenCalledWith({
      Bucket: 'new-bucket',
    });
    expect(loggerMock.info).toHaveBeenCalledWith(
      'Bucket "new-bucket" not found. Creating...',
    );
    expect(loggerMock.info).toHaveBeenCalledWith(
      'Bucket "new-bucket" created.',
    );
  });

  test('createBucket rethrows unexpected errors while logging', async () => {
    const { createBucket } = await loadAwsModule();

    const unexpected = new Error('network fail');
    currentS3Client.send.mockRejectedValueOnce(unexpected);

    await expect(createBucket(currentS3Client, 'bad-bucket')).rejects.toBe(
      unexpected,
    );

    expect(loggerMock.error).toHaveBeenCalledWith(
      'Unexpected error checking bucket:',
      unexpected,
    );
  });
});
