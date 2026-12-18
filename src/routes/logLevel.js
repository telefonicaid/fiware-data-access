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

import express from 'express';

import { getLogLevel, setLogLevel } from '../lib/utils/logger.js';

const router = express.Router();

/**
 * @swagger
 * /logLevel:
 *   get:
 *     tags: [Admin]
 *     operationId: getLogLevel
 *     summary: Retrieve the current log level
 *     description: >
 *       Returns the log level this FDA process is using. It starts as `FDA_LOG_LEVEL` and changes with
 *       `POST /logLevel`. Does not require the `Fiware-Service` header.
 *     responses:
 *       '200':
 *         description: Current log level.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/LogLevel'
 *   post:
 *     tags: [Admin]
 *     operationId: setLogLevel
 *     summary: Change the log level at runtime
 *     description: >
 *       Changes the log level of this FDA process without restarting it. The value is case insensitive and is
 *       returned in upper case. The change applies only to the process that serves the request and is lost on
 *       restart, when `FDA_LOG_LEVEL` applies again. Background jobs already running keep the level they started
 *       with. Does not require the `Fiware-Service` header.
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             required: [level]
 *             properties:
 *               level:
 *                 type: string
 *                 description: One of `INFO`, `WARN`, `ERROR`, `DEBUG`, in any case.
 *                 example: debug
 *     responses:
 *       '200':
 *         description: Log level changed.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/LogLevel'
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 */
router.get('/logLevel', (req, res) => {
  res.status(200).json({ level: getLogLevel() });
});

router.post('/logLevel', (req, res) => {
  const level = setLogLevel(req.body?.level);
  res.status(200).json({ level });
});

export default router;
