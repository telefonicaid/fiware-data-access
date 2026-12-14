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

import Ajv from 'ajv';
import dotenv from 'dotenv';
import clone from 'lodash/clone.js';
import { getBasicLogger } from './utils/logger.js';
import { DEFAULT_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS } from './constants.js';

dotenv.config();
const ajvSchema = new Ajv({ useDefaults: true, coerceTypes: true });

const envVarsSchema = {
  type: 'object',
  properties: {
    FDA_NODE_ENV: {
      type: 'string',
      default: 'development',
      enum: ['development', 'production'],
    },
    FDA_SERVER_PORT: {
      type: 'number',
      default: 8080,
    },
    FDA_PG_POOL_MAX: {
      type: 'number',
      default: 10,
    },
    FDA_PG_POOL_IDLE_TIMEOUT_MS: {
      type: 'number',
      default: 10000,
    },
    FDA_PG_POOL_CONN_TIMEOUT_MS: {
      type: 'number',
      default: 5000,
    },
    FDA_PG_POOL_DB_IDLE_TIMEOUT_MS: {
      type: 'number',
      default: 300000,
    },
    FDA_PG_LOCK_TIMEOUT_MS: {
      type: 'integer',
      minimum: 0,
      maximum: 2147483647,
      default: 0,
    },
    FDA_OBJSTG_USER: {
      type: 'string',
      default: null,
    },
    FDA_OBJSTG_PASSWORD: {
      type: 'string',
      default: null,
    },
    FDA_OBJSTG_PROTOCOL: {
      type: 'string',
      default: 'https',
    },
    FDA_OBJSTG_ENDPOINT: {
      type: 'string',
      default: null,
    },
    FDA_OBJSTG_MAX_POOL_SIZE: {
      type: 'number',
      default: 10,
    },
    FDA_OBJSTG_CONNECTION_TIMEOUT_MS: {
      type: 'integer',
      minimum: 0,
      maximum: 2147483647,
      default: 10000,
    },
    FDA_OBJSTG_SOCKET_TIMEOUT_MS: {
      type: 'integer',
      minimum: 0,
      maximum: 2147483647,
      default: 300000,
    },
    FDA_OBJSTG_EXTENSIONS_DIR: {
      type: 'string',
      default: './duckdb_extensions',
    },
    FDA_MONGO_URI: {
      type: 'string',
      default: null,
    },
    FDA_DUCKDB_DIR: {
      type: 'string',
      default: '/tmp/duckdb',
    },
    FDA_DUCKDB_MEMORY_LIMIT: {
      type: 'string',
      default: '1.0GB',
    },
    FDA_DUCKDB_TEMP_DIR: {
      type: 'string',
      default: '/tmp/duckdb/temp',
    },
    FDA_DUCKDB_MAX_TEMP_SIZE: {
      type: 'string',
      default: '10GB',
    },
    FDA_DUCKDB_MAX_THREADS: {
      type: 'number',
      default: 2,
    },
    FDA_DUCKDB_PRESERVE_INSERTION_ORDER: {
      type: 'boolean',
      default: true,
    },
    FDA_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS: {
      type: 'number',
      default: DEFAULT_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS,
    },
    FDA_DUCKDB_S3_UPLOADER_MAX_FILESIZE: {
      type: 'string',
      default: '50GB',
    },
    FDA_DUCKDB_PARTITIONED_WRITE_MAX_OPEN_FILES: {
      type: 'number',
      default: 8,
    },
    FDA_DUCKDB_SORT_PARTITIONED_EXPORTS: {
      type: 'boolean',
      default: true,
    },
    FDA_MAX_CONCURRENT_REFRESH_JOBS: {
      type: 'number',
      default: 1,
    },
    FDA_UPLOAD_PART_SIZE_MB: {
      type: 'number',
      default: 10,
    },
    FDA_UPLOAD_QUEUE_SIZE: {
      type: 'number',
      default: 1,
    },
    FDA_LOG_LEVEL: {
      type: 'string',
      default: 'INFO',
      enum: ['INFO', 'WARN', 'ERROR', 'DEBUG'],
    },
    FDA_LOG_COMP: {
      type: 'string',
      default: 'FDA',
    },
    FDA_LOG_RES_SIZE: {
      type: 'number',
      default: 100,
    },
    FDA_ROLE_APISERVER: {
      type: 'boolean',
      default: true,
    },
    FDA_ROLE_FETCHER: {
      type: 'boolean',
      default: true,
    },
    FDA_ROLE_SYNCQUERIES: {
      type: 'boolean',
      default: false,
    },
    FDA_FETCHER_HEARTBEAT_INTERVAL_MS: {
      type: 'number',
      default: 60000,
    },
    FDA_FETCHER_BUSY_RETRY_MS: {
      type: 'integer',
      minimum: 1,
      maximum: 2147483647,
      default: 30000,
    },
    FDA_ACCESS_FLUSH_INTERVAL_MS: {
      type: 'integer',
      minimum: 1,
      maximum: 2147483647,
      default: 10000,
    },
    FDA_ON_DEMAND_WAIT_TIMEOUT_MS: {
      type: 'integer',
      minimum: 0,
      default: 30000,
    },
    FDA_ON_DEMAND_POLL_INTERVAL_MS: {
      type: 'integer',
      minimum: 1,
      default: 500,
    },
    FDA_ON_DEMAND_RETRY_BACKOFF_MS: {
      type: 'integer',
      minimum: 0,
      default: 60000,
    },
    FDA_MAX_CONCURRENT_FRESH_QUERIES: {
      type: 'number',
      default: 5,
    },
    FDA_CREATE_DEFAULT_DATA_ACCESS: {
      type: 'boolean',
      default: true,
    },
    FDA_UPLOAD_TMP_DIR: {
      type: 'string',
      default: '/tmp/fda_uploads',
    },
    FDA_MAX_UPLOAD_SIZE: {
      type: 'number',
      default: 1048576 * 50, // 50 MB
    },
  },
};

const envVars = clone(process.env);
const valid = ajvSchema
  .addSchema(envVarsSchema, 'envVarsSchema')
  .validate('envVarsSchema', envVars);

if (!valid) {
  getBasicLogger().error(new Error(ajvSchema.errorsText()));
}

export const config = {
  env: envVars.FDA_NODE_ENV,
  port: envVars.FDA_SERVER_PORT,
  pg: {
    pool: {
      max: envVars.FDA_PG_POOL_MAX,
      idleTimeoutMillis: envVars.FDA_PG_POOL_IDLE_TIMEOUT_MS,
      connectionTimeoutMillis: envVars.FDA_PG_POOL_CONN_TIMEOUT_MS,
      databaseIdleTimeoutMillis: envVars.FDA_PG_POOL_DB_IDLE_TIMEOUT_MS,
    },
    lockTimeoutMs: envVars.FDA_PG_LOCK_TIMEOUT_MS,
  },
  objstg: {
    usr: envVars.FDA_OBJSTG_USER,
    pass: envVars.FDA_OBJSTG_PASSWORD,
    protocol: envVars.FDA_OBJSTG_PROTOCOL,
    endpoint: envVars.FDA_OBJSTG_ENDPOINT,
    maxPoolSize: envVars.FDA_OBJSTG_MAX_POOL_SIZE,
    connectionTimeoutMs: envVars.FDA_OBJSTG_CONNECTION_TIMEOUT_MS,
    socketTimeoutMs: envVars.FDA_OBJSTG_SOCKET_TIMEOUT_MS,
    extensionsDir: envVars.FDA_OBJSTG_EXTENSIONS_DIR,
  },
  duckdb: {
    dir: envVars.FDA_DUCKDB_DIR,
    memoryLimit: envVars.FDA_DUCKDB_MEMORY_LIMIT,
    tempDir: envVars.FDA_DUCKDB_TEMP_DIR,
    maxTempSize: envVars.FDA_DUCKDB_MAX_TEMP_SIZE,
    maxThreads: envVars.FDA_DUCKDB_MAX_THREADS,
    preserveInsertionOrder: envVars.FDA_DUCKDB_PRESERVE_INSERTION_ORDER,
    memorySampleIntervalMs: envVars.FDA_DUCKDB_MEMORY_SAMPLE_INTERVAL_MS,
    s3UploaderMaxFilesize: envVars.FDA_DUCKDB_S3_UPLOADER_MAX_FILESIZE,
    partitionedWriteMaxOpenFiles:
      envVars.FDA_DUCKDB_PARTITIONED_WRITE_MAX_OPEN_FILES,
    sortPartitionedExports: envVars.FDA_DUCKDB_SORT_PARTITIONED_EXPORTS,
  },
  mongo: {
    uri: envVars.FDA_MONGO_URI,
  },
  logger: {
    level: envVars.FDA_LOG_LEVEL,
    comp: envVars.FDA_LOG_COMP,
    resSize: envVars.FDA_LOG_RES_SIZE,
  },
  roles: {
    apiServer: envVars.FDA_ROLE_APISERVER,
    fetcher: envVars.FDA_ROLE_FETCHER,
    syncQueries: envVars.FDA_ROLE_SYNCQUERIES,
  },
  fetcher: {
    heartbeatIntervalMs: envVars.FDA_FETCHER_HEARTBEAT_INTERVAL_MS,
    busyRetryMs: envVars.FDA_FETCHER_BUSY_RETRY_MS,
    maxConcurrentRefreshJobs: envVars.FDA_MAX_CONCURRENT_REFRESH_JOBS,
  },
  accessTracking: {
    flushIntervalMs: envVars.FDA_ACCESS_FLUSH_INTERVAL_MS,
  },
  freshQueries: {
    maxConcurrent: envVars.FDA_MAX_CONCURRENT_FRESH_QUERIES,
  },
  onDemand: {
    waitTimeoutMs: envVars.FDA_ON_DEMAND_WAIT_TIMEOUT_MS,
    pollIntervalMs: envVars.FDA_ON_DEMAND_POLL_INTERVAL_MS,
    retryBackoffMs: envVars.FDA_ON_DEMAND_RETRY_BACKOFF_MS,
  },
  defaultDataAccess: {
    enabled: envVars.FDA_CREATE_DEFAULT_DATA_ACCESS,
  },
  fileUpload: {
    maxSize: envVars.FDA_MAX_UPLOAD_SIZE,
    tmpDir: envVars.FDA_UPLOAD_TMP_DIR,
    partSizeMB: envVars.FDA_UPLOAD_PART_SIZE_MB,
    queueSize: envVars.FDA_UPLOAD_QUEUE_SIZE,
  },
};
