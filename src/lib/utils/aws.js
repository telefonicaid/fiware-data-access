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
  S3Client,
  CreateBucketCommand,
  DeleteObjectCommand,
  HeadBucketCommand,
  CopyObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  DeleteObjectsCommand,
} from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import { config } from '../fdaConfig.js';
import { FDAError, storageQuotaErrorFor } from '../fdaError.js';
import { getBasicLogger } from './logger.js';
import { MAX_KEYS_PER_REQUEST } from '../constants.js';

let s3ClientInstance = null;
const logger = getBasicLogger();

export function getS3Client(endpoint, user, password) {
  if (!s3ClientInstance) {
    s3ClientInstance = new S3Client({
      endpoint,
      region: 'REGION',
      credentials: {
        accessKeyId: user,
        secretAccessKey: password,
      },
      forcePathStyle: true,
      requestHandler: {
        connectionTimeout: config.objstg?.connectionTimeoutMs,
        socketTimeout: config.objstg?.socketTimeoutMs,
      },
    });
  }
  return s3ClientInstance;
}

export async function destroyS3Client() {
  if (s3ClientInstance) {
    await s3ClientInstance.destroy();
    s3ClientInstance = null;
  }
}

export function newUpload(client, bucket, path, body, partSize, queueSize) {
  logger.debug(
    { bucket, path, bodySize: body.length, partSize, queueSize },
    '[DEBUG]: newUpload',
  );
  return new Upload({
    client,
    params: {
      Bucket: bucket,
      Key: path,
      Body: body,
    },
    partSize: partSize * 1024 * 1024,
    queueSize,
  });
}

function isNotFoundError(e) {
  return (
    e?.$metadata?.httpStatusCode === 404 ||
    e?.name === 'NotFound' ||
    e?.name === 'NoSuchKey' ||
    e?.Code === 'NoSuchKey' ||
    e?.code === 'NoSuchKey'
  );
}

export async function getObjectBuffer(s3Client, bucket, path) {
  logger.debug({ bucket, path }, '[DEBUG]: getObjectBuffer');
  try {
    const response = await s3Client.send(
      new GetObjectCommand({
        Bucket: bucket,
        Key: path,
      }),
    );
    return Buffer.from(await response.Body.transformToByteArray());
  } catch (e) {
    if (isNotFoundError(e)) {
      throw new FDAError(
        500,
        'S3ObjectNotFound',
        `File ${path} not found in bucket ${bucket}`,
      );
    }

    throw new FDAError(
      500,
      'S3ServerError',
      `Error reading file ${path} in bucket ${bucket}: ${e}`,
    );
  }
}

export async function dropFile(s3Client, bucket, path) {
  logger.debug({ bucket, path }, '[DEBUG]: dropFile');
  try {
    await s3Client.send(
      new DeleteObjectCommand({
        Bucket: bucket,
        Key: path,
      }),
    );
  } catch (e) {
    if (isNotFoundError(e)) {
      return;
    }

    throw new FDAError(
      500,
      'S3ServerError',
      `Error deleting file ${path} in bucket ${bucket}: ${e}`,
    );
  }
}

export async function dropFiles(s3Client, bucket, objsToRemove) {
  logger.debug(
    { bucket, objects: objsToRemove?.length ?? 0 },
    '[DEBUG]: dropFiles',
  );

  if (!objsToRemove?.length) {
    return;
  }

  try {
    for (
      let offset = 0;
      offset < objsToRemove.length;
      offset += MAX_KEYS_PER_REQUEST
    ) {
      const batch = objsToRemove.slice(offset, offset + MAX_KEYS_PER_REQUEST);
      await s3Client.send(
        new DeleteObjectsCommand({
          Bucket: bucket,
          Delete: {
            Objects: batch.map((k) => ({ Key: k })),
          },
        }),
      );
    }
  } catch (e) {
    throw new FDAError(
      500,
      'S3ServerError',
      `Error deleting ${objsToRemove.length} objects in bucket ${bucket}: ${e}`,
    );
  }
}

export async function moveObject(s3Client, bucket, sourceKey, destKey) {
  logger.debug({ bucket, sourceKey, destKey }, '[DEBUG]: moveObject');
  try {
    await s3Client.send(
      new CopyObjectCommand({
        Bucket: bucket,
        CopySource: sourceKey,
        Key: destKey,
      }),
    );
  } catch (e) {
    throw (
      storageQuotaErrorFor(e, bucket) ??
      new FDAError(
        500,
        'S3ServerError',
        `Error moving ${sourceKey} into ${destKey}: ${e}`,
      )
    );
  }
}

export async function listObjectsWithSize(s3Client, bucket, prefix) {
  logger.debug({ bucket, prefix }, '[DEBUG]: listObjectsWithSize');
  const objects = [];
  let continuationToken;

  try {
    do {
      const response = await s3Client.send(
        new ListObjectsV2Command({
          Bucket: bucket,
          Prefix: prefix,
          ContinuationToken: continuationToken,
        }),
      );

      for (const obj of response.Contents || []) {
        objects.push({ key: obj.Key, size: obj.Size ?? 0 });
      }

      continuationToken = response.IsTruncated
        ? response.NextContinuationToken
        : undefined;
    } while (continuationToken);
  } catch (e) {
    throw new FDAError(
      500,
      'S3ServerError',
      `Error listing objects in bucket ${bucket} and path ${prefix}: ${e}`,
    );
  }

  return objects;
}

export async function listObjects(s3Client, bucket, prefix) {
  const objects = await listObjectsWithSize(s3Client, bucket, prefix);
  return objects.map((obj) => obj.key);
}

export async function createBucket(s3Client, bucket) {
  try {
    await s3Client.send(new HeadBucketCommand({ Bucket: bucket }));
    logger.info(`Bucket "${bucket}" already exists.`);
  } catch (err) {
    if (err.$metadata && err.$metadata.httpStatusCode === 404) {
      logger.info(`Bucket "${bucket}" not found. Creating...`);

      await s3Client.send(new CreateBucketCommand({ Bucket: bucket }));
      logger.info(`Bucket "${bucket}" created.`);
    } else {
      logger.error('Unexpected error checking bucket:', err);
      throw err;
    }
  }
}
