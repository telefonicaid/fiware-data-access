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

import { Agenda } from 'agenda';
import { MongoBackend } from '@agendajs/mongo-backend';
import { config } from './fdaConfig.js';
import { getBasicLogger } from './utils/logger.js';

const logger = getBasicLogger();

let agenda;

export function initAgenda() {
  if (agenda) {
    return agenda;
  }

  agenda = new Agenda({
    backend: new MongoBackend({
      address: config.mongo.uri,
      collection: 'agendaJobs',
    }),
    removeOnComplete: true,
  });

  agenda.on('error', (err) => logger.error('Agenda error:', err));

  return agenda;
}

export function getAgenda() {
  if (!agenda) {
    throw new Error('Agenda not initialized');
  }
  return agenda;
}

export async function keepAlive(renew, intervalMs, work) {
  let renewal = Promise.resolve();
  let renewing = false;

  const timer = setInterval(() => {
    if (!renewing) {
      renewing = true;
      renewal = renew()
        .catch((err) => logger.warn({ err }, '[Jobs] Renewal failed'))
        .finally(() => {
          renewing = false;
        });
    }
  }, intervalMs);
  timer.unref();

  try {
    return await work();
  } finally {
    clearInterval(timer);
    await renewal;
  }
}

export async function keepJobLocked(job, work) {
  const { name, data } = job.attrs;
  const { lockLifetime } = getAgenda().definitions[name];
  const startedAt = Date.now();

  const getContext = () => ({
    job: name,
    service: data?.service,
    servicePath: data?.servicePath,
    fdaId: data?.fdaId,
    durationMs: Date.now() - startedAt,
  });

  const renew = async () => {
    try {
      await job.touch();
      return true;
    } catch (err) {
      logger.warn({ ...getContext(), err }, '[Jobs] Could not renew job lock');
      return false;
    }
  };

  const renewWhileRunning = async () => {
    const context = getContext();
    if (await renew()) {
      logger.info(context, '[Jobs] Job still running, lock renewed');
    }
  };

  await renew();

  return keepAlive(renewWhileRunning, lockLifetime / 3, work);
}

export async function shutdownAgenda() {
  if (agenda) {
    await agenda.drain();
    logger.info('[Jobs] Agenda drained');
  }
}
