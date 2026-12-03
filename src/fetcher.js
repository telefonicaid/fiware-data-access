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

import { getAgenda, keepJobLocked } from './lib/jobs.js';
import {
  cleanPartition,
  processFDAAsync,
  processUploadFDAJob,
} from './lib/fda.js';
import {
  getBasicLogger,
  createChildLogger,
  runWithLogger,
} from './lib/utils/logger.js';
import { config } from './lib/fdaConfig.js';
import { v4 as uuidv4 } from 'uuid';

const logger = getBasicLogger();

import { SCHEDULED_REFRESHES } from './lib/constants.js';

const isFDABusy = (error) => error?.type === 'FDABusy';

export async function startFetcher() {
  const agenda = getAgenda();

  const refreshFDA = async (job) => {
    const {
      fdaId,
      query,
      service,
      servicePath,
      timeColumn,
      refreshPolicy,
      objStgConf,
      datasourceId,
    } = job.attrs.data;

    const jobLogger = createChildLogger({
      service: service || 'n/a',
      subservice: servicePath || 'n/a',
      op: 'refresh-fda',
      corr: job.attrs._id ? `job-${job.attrs._id}` : uuidv4(),
    });

    await runWithLogger(jobLogger, async () => {
      const start = Date.now();
      jobLogger.info({ fdaId }, 'Job started: refresh-fda');
      try {
        await processFDAAsync(
          fdaId,
          query,
          service,
          servicePath,
          timeColumn,
          refreshPolicy,
          objStgConf,
          datasourceId,
          SCHEDULED_REFRESHES[job.attrs.name],
        );
        jobLogger.info(
          { fdaId, durationMs: Date.now() - start },
          'Job completed successfully: refresh-fda',
        );
      } catch (e) {
        if (isFDABusy(e)) {
          jobLogger.info(
            { fdaId, retryInMs: config.fetcher.busyRetryMs },
            'FDA is being refreshed by another job, retrying later: refresh-fda',
          );
          throw e;
        }
        jobLogger.error(
          { err: e, fdaId, durationMs: Date.now() - start },
          'Job failed: refresh-fda',
        );
      }
    });
  };

  const cleanPartitionFDA = async (job) => {
    const { fdaId, service, servicePath, windowSize, objStgConf } =
      job.attrs.data;

    const jobLogger = createChildLogger({
      service: service || 'n/a',
      subservice: servicePath || 'n/a',
      op: 'clean-partition',
      corr: job.attrs._id ? `job-${job.attrs._id}` : uuidv4(),
    });

    await runWithLogger(jobLogger, async () => {
      const start = Date.now();
      jobLogger.info({ fdaId }, 'Job started: clean-partition');
      try {
        await cleanPartition(
          service,
          fdaId,
          windowSize,
          objStgConf,
          servicePath,
        );
        jobLogger.info(
          { fdaId, durationMs: Date.now() - start },
          'Job completed successfully: clean-partition',
        );
      } catch (e) {
        jobLogger.error(
          { err: e, fdaId, durationMs: Date.now() - start },
          'Job failed: clean-partition',
        );
      }
    });
  };

  const uploadFDAJob = async (job) => {
    const {
      fdaId,
      service,
      servicePath,
      visibility,
      uploadKey,
      tempFilePath,
      originalname,
      mimetype,
      description,
      timeColumn,
      objStgConf,
      cached,
      defaultDataAccessEnabled,
    } = job.attrs.data;

    const jobLogger = createChildLogger({
      service: service || 'n/a',
      subservice: servicePath || 'n/a',
      op: 'upload-fda',
      corr: job.attrs._id ? `job-${job.attrs._id}` : uuidv4(),
    });

    await runWithLogger(jobLogger, async () => {
      const start = Date.now();
      jobLogger.info({ fdaId }, 'Job started: upload-fda');
      try {
        await processUploadFDAJob({
          fdaId,
          service,
          servicePath,
          visibility,
          uploadKey,
          tempFilePath,
          originalname,
          mimetype,
          description,
          timeColumn,
          objStgConf,
          cached,
          defaultDataAccessEnabled,
        });
        jobLogger.info(
          { fdaId, durationMs: Date.now() - start },
          'Job completed successfully: upload-fda',
        );
      } catch (e) {
        jobLogger.error(
          { err: e, fdaId, durationMs: Date.now() - start },
          'Job failed: upload-fda',
        );
      }
    });
  };

  const defineJob = (name, handler, options) =>
    agenda.define(
      name,
      (job) => keepJobLocked(job, () => handler(job)),
      options,
    );

  const refreshConcurrency =
    Number(config.fetcher?.maxConcurrentRefreshJobs) || 1;
  const refreshJobOptions = {
    concurrency: refreshConcurrency,
    lockLimit: refreshConcurrency,
    backoff: ({ error }) =>
      isFDABusy(error) ? config.fetcher.busyRetryMs : null,
  };

  defineJob('refresh-fda', refreshFDA, refreshJobOptions);
  defineJob('refresh-fda-recurring', refreshFDA, refreshJobOptions);
  defineJob('consistency-refresh-fda-recurring', refreshFDA, refreshJobOptions);
  defineJob('clean-partition', cleanPartitionFDA);
  defineJob('clean-partition-recurring', cleanPartitionFDA);
  defineJob('upload-fda', uploadFDAJob);

  await agenda.start();
  logger.info('[Fetcher] Agenda started');

  let heartbeatTimer;
  if (config.fetcher.heartbeatIntervalMs > 0) {
    heartbeatTimer = setInterval(async () => {
      const { formatDuckDBMemory, getDuckDBMemorySnapshot } = await import(
        './lib/utils/db.js'
      );
      const snapshot = await getDuckDBMemorySnapshot();
      logger.info(formatDuckDBMemory(snapshot), '[Fetcher] Heartbeat: alive');
    }, config.fetcher.heartbeatIntervalMs);

    heartbeatTimer.unref();
  }
}
