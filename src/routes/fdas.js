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

import {
  getFDAs,
  fetchFDA,
  getFDA,
  putFDA,
  deleteFDA,
  uploadFDA,
} from '../lib/fda.js';
import { config } from '../lib/fdaConfig.js';
import { uploadMiddleware } from '../lib/uploads.js';
import {
  validateAllowedFieldsBody,
  parseBooleanQueryParam,
  deleteTempFile,
} from '../lib/utils/utils.js';
import {
  parseValidationMode,
  validateFdaId,
} from '../lib/utils/routeHelpers.js';

const router = express.Router();

/**
 * @swagger
 * /{visibility}/fdas:
 *   get:
 *     tags: [FDAs]
 *     operationId: listFdas
 *     summary: List FDAs
 *     description: Returns all the FDAs for the given `service`, `servicePath` and `visibility`.
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *     responses:
 *       '200':
 *         description: >
 *           Array of FDAs. Each element includes `id` and excludes context/internal fields (`_id`, `fdaId`,
 *           `service`, `visibility`, `servicePath`) since those are already provided by the request scope.
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/FdaListItem'
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 */
router.get('/:visibility/fdas', async (req, res) => {
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');
  const { visibility } = req.params;

  if (!service || !servicePath || !visibility) {
    return res.status(400).json({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
  }

  const fdas = await getFDAs(service, visibility, servicePath);
  return res.status(200).json(fdas);
});

/**
 * @swagger
 * /{visibility}/fdas:
 *   post:
 *     tags: [FDAs]
 *     operationId: createFda
 *     summary: Create FDA
 *     description: >
 *       Creates a new FDA. Processing is asynchronous: the response only confirms the request was accepted.
 *       `validationMode: "unchecked"` skips synchronous schema validation and automatic `defaultDataAccess`
 *       creation, useful for heavy queries. Only-fresh FDAs (`cached: false`) always get the fixed
 *       `defaultDataAccess`.
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *       - name: defaultDataAccess
 *         in: query
 *         required: false
 *         description: >
 *           Overrides the instance default (`FDA_CREATE_DEFAULT_DATA_ACCESS`, itself defaulting to `true`) and
 *           enables/disables automatic `defaultDataAccess` creation for this FDA. Ignored when the body's
 *           `validationMode` is `unchecked` or `cached` is `false`.
 *         schema:
 *           type: boolean
 *         example: false
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/FdaCreateRequest'
 *           examples:
 *             interval:
 *               summary: Cached FDA with interval refresh
 *               value:
 *                 id: fda_alarms
 *                 datasourceId: default
 *                 query: SELECT * FROM public.alarms
 *                 description: FDA de alarmas del sistema
 *                 refreshPolicy:
 *                   type: interval
 *                   params:
 *                     refreshInterval: 1 hour
 *                 cached: true
 *             onDemand:
 *               summary: Cached FDA fetched only when queried, expiring after maxAge
 *               value:
 *                 id: fda_alarms_on_demand
 *                 query: SELECT * FROM public.alarms
 *                 refreshPolicy:
 *                   type: onDemand
 *                   params:
 *                     maxAge: 15 minutes
 *             lazy:
 *               summary: Cached FDA with interval refresh that starts on the first query
 *               value:
 *                 id: fda_alarms_lazy
 *                 query: SELECT * FROM public.alarms
 *                 refreshPolicy:
 *                   type: interval
 *                   params:
 *                     refreshInterval: 1 hour
 *                 lazy: true
 *             onlyFresh:
 *               summary: Only-fresh FDA (no parquet snapshot, always queried against the datasource)
 *               value:
 *                 id: fda_live_alarms
 *                 query: SELECT * FROM public.alarms
 *                 description: Only-fresh FDA
 *                 cached: false
 *             mongo:
 *               summary: Cached FDA over a MongoDB datasource
 *               value:
 *                 id: fda_mongo_events
 *                 datasourceId: mongo-default
 *                 query:
 *                   collection: events
 *                   filter:
 *                     site: lab
 *                   projection:
 *                     device: 1
 *                     status: 1
 *                     reading: 1
 *                 description: Mongo cached FDA
 *                 cached: true
 *             onlyFreshMongo:
 *               summary: Only-fresh FDA over a MongoDB datasource
 *               value:
 *                 id: fda_mongo_live_events
 *                 datasourceId: mongo-default
 *                 query:
 *                   collection: events
 *                   filter:
 *                     site: lab
 *                   projection:
 *                     device: 1
 *                     status: 1
 *                     reading: 1
 *                 description: Only-fresh Mongo FDA
 *                 cached: false
 *     responses:
 *       '202':
 *         description: FDA creation accepted; processing continues asynchronously.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/PendingStatus'
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 *       '404':
 *         description: '`DatasourceNotFound`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '409':
 *         description: '`DuplicatedKey`: an FDA with this id already exists for the service.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 */
router.post('/:visibility/fdas', async (req, res) => {
  const body = req.body ?? {};
  validateAllowedFieldsBody(body, [
    'id',
    'query',
    'description',
    'refreshPolicy',
    'timeColumn',
    'objStgConf',
    'cached',
    'datasourceId',
    'validationMode',
    'maxDownloads',
    'expirationDate',
    'validityPeriod',
    'lazy',
  ]);
  const {
    id,
    query,
    description,
    refreshPolicy,
    timeColumn,
    objStgConf,
    cached,
    datasourceId,
    validationMode,
    maxDownloads,
    expirationDate,
    validityPeriod,
    lazy,
  } = body;
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');
  const { visibility } = req.params;
  const defaultDataAccessByConfig = config.defaultDataAccess?.enabled ?? true;
  const defaultDataAccessEnabled =
    req.query.defaultDataAccess === undefined
      ? defaultDataAccessByConfig
      : parseBooleanQueryParam(
          req.query.defaultDataAccess,
          'defaultDataAccess',
          true,
        );
  const cachedEnabled =
    cached === undefined
      ? true
      : parseBooleanQueryParam(cached, 'cached', true);
  const resolvedValidationMode = parseValidationMode(validationMode);
  const lazyEnabled =
    lazy === undefined ? undefined : parseBooleanQueryParam(lazy, 'lazy');

  if (!id || !query || !service || !servicePath || !visibility) {
    return res.status(400).json({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
  }

  validateFdaId(id);

  const finalRefreshPolicy = refreshPolicy ?? { type: 'none' };
  const finalObjStgConf = objStgConf ?? {};

  const { status } = await fetchFDA({
    fdaId: id,
    query,
    service,
    visibility,
    servicePath,
    description,
    refreshPolicy: finalRefreshPolicy,
    timeColumn,
    objStgConf: finalObjStgConf,
    defaultDataAccessEnabled,
    cached: cachedEnabled,
    datasourceId,
    validationMode: resolvedValidationMode,
    downloadOptions: { maxDownloads, expirationDate, validityPeriod },
    lazy: lazyEnabled,
  });

  return res.status(202).json({
    id,
    status,
  });
});

function badRequest(res, req, description) {
  deleteTempFile(req.file);
  return res.status(400).json({
    error: 'BadRequest',
    description,
  });
}

function parseObjStgConf(objStgConf) {
  if (!objStgConf) {
    return {};
  }

  return typeof objStgConf === 'string' ? JSON.parse(objStgConf) : objStgConf;
}

function validateUploadRequest(req, res) {
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');

  if (!service || !servicePath) {
    badRequest(
      res,
      req,
      'Missing Fiware-Service and Fiware-ServicePath headers',
    );
    return null;
  }

  const {
    id,
    description,
    timeColumn,
    objStgConf,
    defaultDataAccess,
    refreshPolicy,
  } = req.body;

  if (!id) {
    badRequest(res, req, 'Missing "id" field in the form');
    return null;
  }

  try {
    validateFdaId(id);
  } catch (error) {
    badRequest(res, req, error.message);
    return null;
  }

  if (!req.file) {
    badRequest(res, req, 'Missing file (form field "file")');
    return null;
  }

  let defaultDataAccessBool;
  try {
    defaultDataAccessBool =
      defaultDataAccess === undefined
        ? config.defaultDataAccess?.enabled ?? true
        : parseBooleanQueryParam(defaultDataAccess, 'defaultDataAccess', true);
  } catch (error) {
    badRequest(res, req, error.message);
    return null;
  }

  let objStgConfParsed;
  try {
    objStgConfParsed = parseObjStgConf(objStgConf);
  } catch {
    badRequest(res, req, 'objStgConf must be a valid JSON object');
    return null;
  }

  if (refreshPolicy !== undefined) {
    let parsedRefreshPolicy;
    try {
      parsedRefreshPolicy =
        typeof refreshPolicy === 'string'
          ? JSON.parse(refreshPolicy)
          : refreshPolicy;
    } catch {
      badRequest(res, req, 'refreshPolicy must be a valid JSON object');
      return null;
    }

    if (parsedRefreshPolicy?.type !== 'none') {
      badRequest(
        res,
        req,
        'Upload FDAs cannot have a refreshPolicy; omit it or set {"type":"none"}',
      );
      return null;
    }
  }

  return {
    service,
    servicePath,
    id,
    description,
    timeColumn,
    defaultDataAccessBool,
    objStgConfParsed,
  };
}

/**
 * @swagger
 * /{visibility}/fdas/upload:
 *   post:
 *     tags: [FDAs]
 *     operationId: uploadFda
 *     summary: Create FDA from an uploaded tabular file
 *     description: >
 *       Creates a cached FDA from a tabular file (CSV, XLS or XLSX) using `multipart/form-data`. Always creates
 *       upload-based FDAs with `validationMode: "strict"`; `datasourceId` and `query` are stored as `null`.
 *       `refreshPolicy` is not allowed on uploads (omit it or set `{"type":"none"}`).
 *
 *
 *       Synchronous prevalidation returns `400` for invalid `objStgConf`/`refreshPolicy`, `415` for unsupported
 *       file types, and `413` for files above the configured size limit. If prevalidation passes, the file is
 *       stored in the bucket of the service before answering; if that fails the FDA is not created and the
 *       response is `503`, or `507` when the bucket quota is exceeded. Processing (parsing, Parquet conversion,
 *       optional default DA creation) then continues asynchronously in the Fetcher; semantic issues
 *       found while processing (e.g. a missing `timeColumn` in the uploaded headers) leave the FDA in
 *       `status: failed`.
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *     requestBody:
 *       required: true
 *       content:
 *         multipart/form-data:
 *           schema:
 *             $ref: '#/components/schemas/FdaUploadRequest'
 *           encoding:
 *             file:
 *               contentType: text/csv, application/vnd.ms-excel, application/vnd.openxmlformats-officedocument.spreadsheetml.sheet
 *     responses:
 *       '202':
 *         description: Upload accepted; processing continues asynchronously.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/PendingStatus'
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 *       '413':
 *         description: '`PayloadTooLarge`: the file exceeds `FDA_MAX_UPLOAD_SIZE` (50 MB by default).'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '415':
 *         description: '`UnsupportedMediaType`: the file is not CSV/XLS/XLSX.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '503':
 *         description: '`UploadError`: the file could not be stored in object storage.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '507':
 *         description: '`StorageQuotaExceeded`: the bucket quota of the service does not leave room for the file.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 */
router.post('/:visibility/fdas/upload', (req, res) => {
  uploadMiddleware(req, res, async (err) => {
    if (err) {
      deleteTempFile(req.file);

      if (err.code === 'LIMIT_FILE_SIZE') {
        return res.status(413).json({
          error: 'PayloadTooLarge',
          description: 'The file exceeds the maximum allowed size.',
        });
      }

      return res.status(err.status || 400).json({
        error: err.type || 'BadRequest',
        description: err.message,
      });
    }

    const uploadData = validateUploadRequest(req, res);
    if (!uploadData) {
      return undefined;
    }

    const { visibility } = req.params;

    try {
      const result = await uploadFDA({
        fdaId: uploadData.id,
        tempFilePath: req.file.path,
        originalname: req.file.originalname,
        mimetype: req.file.mimetype,
        service: uploadData.service,
        visibility,
        servicePath: uploadData.servicePath,
        description: uploadData.description,
        timeColumn: uploadData.timeColumn,
        objStgConf: uploadData.objStgConfParsed,
        cached: true,
        defaultDataAccessEnabled: uploadData.defaultDataAccessBool,
        maxDownloads:
          req.body.maxDownloads === undefined || req.body.maxDownloads === ''
            ? undefined
            : Number(req.body.maxDownloads),
        expirationDate:
          req.body.expirationDate === '' ? undefined : req.body.expirationDate,
        validityPeriod:
          req.body.validityPeriod === '' ? undefined : req.body.validityPeriod,
      });

      return res.status(202).json({
        id: result.id,
        status: result.status,
      });
    } catch (error) {
      return res.status(error.status || 500).json({
        error: error.type || 'InternalServerError',
        description: error.message,
      });
    } finally {
      deleteTempFile(req.file);
    }
  });
});

/**
 * @swagger
 * /{visibility}/fdas/{fdaId}:
 *   get:
 *     tags: [FDAs]
 *     operationId: getFda
 *     summary: Get FDA
 *     description: Returns the requested FDA.
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FdaIdPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *     responses:
 *       '200':
 *         description: >
 *           FDA data, excluding redundant context/internal fields (`_id`, `fdaId`, `service`, `visibility`,
 *           `servicePath`, and here also `id`, which is already known from the request path).
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/FdaDetail'
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 *       '403':
 *         description: '`VisibilityMismatch`: the FDA exists but was created under a different `visibility`.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '404':
 *         description: '`FDANotFound`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 */
router.get('/:visibility/fdas/:fdaId', async (req, res) => {
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');
  const { visibility, fdaId } = req.params;

  if (!fdaId || !service || !servicePath || !visibility) {
    return res.status(400).json({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
  }

  const fda = await getFDA(service, fdaId, visibility, servicePath);
  return res.status(200).json(fda);
});

/**
 * @swagger
 * /{visibility}/fdas/{fdaId}:
 *   put:
 *     tags: [FDAs]
 *     operationId: regenerateFda
 *     summary: Regenerate FDA
 *     description: >
 *       Regenerates the FDA, fetching the source data again. For PostgreSQL FDAs in `strict` mode, the source
 *       query is validated first. Returns `409` if the FDA is currently being processed, or if it is configured
 *       as only-fresh (`cached: false`, which does not support manual regeneration).
 *
 *       An optional body updates some FDA properties before regenerating it. Without a body (or with `{}`) the
 *       FDA is only regenerated. `query`, `datasourceId`, `cached` and `lazy` cannot be changed. The new values are
 *       validated against the source query (`strict` mode) and against each other (same rules as on creation).
 *       `refreshPolicy` replaces the stored one; `objStgConf` is merged into the stored one. Changing
 *       `refreshPolicy`, `timeColumn` or `objStgConf` recreates the scheduled refresh jobs. Changing
 *       `objStgConf.partition`, or the `timeColumn` of a partitioned FDA, deletes the stored data and rebuilds
 *       it from scratch, so the FDA cannot be queried until the regeneration completes. A `compression`-only
 *       change applies to files written from then on. `refreshPolicy` accepts `onDemand` (with `maxAge`), which
 *       makes the FDA lazy. On a lazy FDA never fetched the values are stored and its first fetch is enqueued.
 *
 *       `maxDownloads`, `expirationDate` and `validityPeriod` update the download restrictions independently
 *       (`expirationDate` and `validityPeriod` are mutually exclusive). `validityPeriod` starts counting from the
 *       update, `null` removes that limit, and `downloadsUsed` is kept, so raising `maxDownloads` re-enables an
 *       exhausted FDA.
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FdaIdPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *     requestBody:
 *       required: false
 *       content:
 *         application/json:
 *           schema:
 *             type: object
 *             additionalProperties: false
 *             properties:
 *               description:
 *                 type: string
 *               timeColumn:
 *                 type: string
 *                 nullable: true
 *               validationMode:
 *                 type: string
 *                 enum: [strict, unchecked]
 *               refreshPolicy:
 *                 $ref: '#/components/schemas/RefreshPolicy'
 *               objStgConf:
 *                 $ref: '#/components/schemas/ObjStgConf'
 *               maxDownloads:
 *                 type: integer
 *                 minimum: 1
 *                 maximum: 9007199254740991
 *                 nullable: true
 *               expirationDate:
 *                 type: string
 *                 format: date-time
 *                 nullable: true
 *               validityPeriod:
 *                 type: string
 *                 pattern: '^(?:(\d+)\s+)?(second|minute|hour|day|week|month|year)s?$'
 *                 nullable: true
 *           examples:
 *             changeRefreshPolicy:
 *               summary: Refresh the whole FDA every hour
 *               value:
 *                 refreshPolicy:
 *                   type: interval
 *                   params:
 *                     refreshInterval: 1 hour
 *             repartition:
 *               summary: Partition the stored data by month
 *               value:
 *                 timeColumn: observedAt
 *                 objStgConf:
 *                   partition: month
 *             extendDownloads:
 *               summary: Allow 10 downloads during the next 7 days
 *               value:
 *                 maxDownloads: 10
 *                 validityPeriod: 7 days
 *             removeDownloadLimits:
 *               summary: Remove the download restrictions
 *               value:
 *                 maxDownloads: null
 *                 expirationDate: null
 *     responses:
 *       '200':
 *         description: >
 *           FDA created from an uploaded file: the new values are stored without regenerating it (it has no source
 *           to refetch from). Returns the FDA's current `status`.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/PendingStatus'
 *       '202':
 *         description: Regeneration accepted; processing continues asynchronously.
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/PendingStatus'
 *       '400':
 *         description: >
 *           `BadRequest`, including body fields that cannot be updated. `InvalidUpdateBody` when the new values
 *           are not valid. `InvalidParam` when the source query of a `strict` PostgreSQL FDA is no longer valid
 *           (for example, its `timeColumn` was removed from the source table).
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '403':
 *         description: '`VisibilityMismatch`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '404':
 *         description: '`FDANotFound`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '409':
 *         description: >
 *           FDA is currently processing, is only-fresh and does not support regeneration, or was created from an
 *           uploaded file (no source query to regenerate it from) and no body is sent (`FDAUploadNotRegenerable`).
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 */
router.put('/:visibility/fdas/:fdaId', async (req, res) => {
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');
  const { visibility, fdaId } = req.params;
  const body = req.body ?? {};
  // query, datasourceId and cached are not updatable: DAs could stop working.
  // lazy is not either: it only matters before the first fetch
  const updatableFields = [
    'description',
    'refreshPolicy',
    'timeColumn',
    'objStgConf',
    'validationMode',
    'maxDownloads',
    'expirationDate',
    'validityPeriod',
  ];
  validateAllowedFieldsBody(body, updatableFields);

  const updates = Object.fromEntries(
    updatableFields
      .filter((field) => body[field] !== undefined)
      .map((field) => [field, body[field]]),
  );

  if (!service || !fdaId || !servicePath || !visibility) {
    return res.status(400).json({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
  }

  const { regenerated, status } = await putFDA(
    service,
    fdaId,
    visibility,
    servicePath,
    updates,
  );

  if (!regenerated) {
    return res.status(200).json({ id: fdaId, status });
  }

  return res.status(202).json({
    id: fdaId,
    status: 'pending',
  });
});

/**
 * @swagger
 * /{visibility}/fdas/{fdaId}:
 *   delete:
 *     tags: [FDAs]
 *     operationId: deleteFda
 *     summary: Delete FDA
 *     description: >
 *       Deletes the FDA. Deleting an FDA cascades to delete all DAs belonging to it. Returns `409` while the FDA
 *       is being processed (status other than `completed`, `failed` or `idle`).
 *     parameters:
 *       - $ref: '#/components/parameters/VisibilityPath'
 *       - $ref: '#/components/parameters/FdaIdPath'
 *       - $ref: '#/components/parameters/FiwareServiceHeader'
 *       - $ref: '#/components/parameters/FiwareServicePathHeader'
 *     responses:
 *       '204':
 *         description: FDA (and its DAs) deleted.
 *       '400':
 *         $ref: '#/components/responses/BadRequest'
 *       '403':
 *         description: '`VisibilityMismatch`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '404':
 *         description: '`FDANotFound`'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 *       '409':
 *         description: '`FDAProcessing`: the FDA is being fetched; retry once its status is `completed` or `failed`.'
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Error'
 */
router.delete('/:visibility/fdas/:fdaId', async (req, res) => {
  const service = req.get('Fiware-Service');
  const servicePath = req.get('Fiware-ServicePath');
  const { visibility, fdaId } = req.params;

  if (!service || !fdaId || !servicePath || !visibility) {
    return res.status(400).json({
      error: 'BadRequest',
      description: 'Missing params in the request',
    });
  }

  await deleteFDA(service, fdaId, visibility, servicePath);
  return res.sendStatus(204);
});

export default router;
