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

import xlsx from 'xlsx';
import fs from 'node:fs';
import { parse as csvParse } from 'csv-parse/sync';
import { CronExpressionParser } from 'cron-parser';

import { FDAError } from '../fdaError.js';
import { getBasicLogger } from './logger.js';
import {
  VALID_VISIBILITIES_SET,
  DURATION_UNITS_MS,
  VALID_WINDOW_FETCH_SIZES,
} from '../constants.js';
import { getDownloadMetadata } from './downloadPolicy.js';
const logger = getBasicLogger();

let activeFreshQueries = 0;

function toIsoFromMicros(value) {
  const micros = Number(value);
  if (!Number.isFinite(micros)) {
    return undefined;
  }

  return new Date(micros / 1000).toISOString();
}

function toIsoFromTimestampString(value) {
  const match = value.match(
    /^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}(?:\.\d+)?)([+-]\d{2})(?::?(\d{2}))?$/,
  );
  if (!match) {
    return undefined;
  }

  const [, datePart, timePart, offsetHours, offsetMinutes = '00'] = match;
  const parsed = new Date(
    `${datePart}T${timePart}${offsetHours}:${offsetMinutes}`,
  );
  if (Number.isNaN(parsed.getTime())) {
    return undefined;
  }

  return parsed.toISOString();
}

function isObjectId(obj) {
  return (
    obj !== null &&
    typeof obj === 'object' &&
    obj._bsontype === 'ObjectId' &&
    typeof obj.toHexString === 'function'
  );
}

function isDuckDBDecimal(obj) {
  return (
    obj !== null &&
    typeof obj === 'object' &&
    typeof obj.value === 'bigint' &&
    Number.isInteger(obj.width) &&
    Number.isInteger(obj.scale) &&
    typeof obj.toDouble === 'function'
  );
}

export function toJsonInteger(value) {
  const num = Number(value);
  return Number.isSafeInteger(num) ? num : JSON.rawJSON(String(value));
}

// Normalize runtime values so downstream serializers emit stable output.
export function normalizeForSerialization(obj) {
  if (typeof obj === 'bigint') {
    return toJsonInteger(obj);
  }

  if (JSON.isRawJSON(obj)) {
    return obj;
  }

  if (isDuckDBDecimal(obj)) {
    return obj.toString();
  }

  if (typeof obj === 'string') {
    return toIsoFromTimestampString(obj) ?? obj;
  }

  if (obj instanceof Date) {
    return obj.toISOString();
  }

  if (isObjectId(obj)) {
    return obj.toHexString();
  }

  if (Array.isArray(obj)) {
    return obj.map(normalizeForSerialization);
  }

  if (obj !== null && typeof obj === 'object') {
    return normalizeObject(obj);
  }

  return obj;
}

function normalizeObject(obj) {
  const keys = Object.keys(obj);

  if (keys.length === 1 && keys[0] === 'micros') {
    const isoDate = toIsoFromMicros(obj.micros);
    if (isoDate) {
      return isoDate;
    }
  }

  const converted = {};
  for (const key of keys) {
    converted[key] = normalizeForSerialization(obj[key]);
  }
  return converted;
}

// Validate that the request body only contains allowed fields
export function validateAllowedFieldsBody(body, allowedFields) {
  const safeBody = body ?? {};
  const keys = Object.keys(safeBody);
  const invalid = keys.filter((k) => !allowedFields.includes(k));
  if (invalid.length > 0) {
    logger.warn(`Invalid fields in request body: ${invalid.join(', ')}`);
    const err = new Error(`Invalid fields in request body, check your request`);
    err.status = 400;
    err.type = 'BadRequest';
    throw err;
  }
}

export function validateForbiddenFieldsQuery(query, forbiddenFields) {
  const keys = Object.keys(query);
  const invalid = keys.filter((k) => forbiddenFields.includes(k));
  if (invalid.length > 0) {
    const err = new Error(
      'Invalid fields in request query, check your request',
    );
    err.status = 400;
    err.type = 'BadRequest';
    throw err;
  }
}

export function parseBooleanQueryParam(value, name, defaultValue = false) {
  if (value === undefined) {
    return defaultValue;
  }

  if (value === true || value === false) {
    return value;
  }

  if (typeof value !== 'string') {
    throw new FDAError(
      400,
      'BadRequest',
      `Query param "${name}" must be a boolean.`,
    );
  }

  const normalized = value.trim().toLowerCase();
  if (normalized === 'true' || normalized === '1') {
    return true;
  }

  if (normalized === 'false' || normalized === '0') {
    return false;
  }

  throw new FDAError(
    400,
    'BadRequest',
    `Query param "${name}" must be a boolean.`,
  );
}

export function assertFreshQueriesEnabled(isEnabled) {
  if (!isEnabled) {
    throw new FDAError(
      503,
      'SyncQueriesDisabled',
      'Fresh query mode is disabled in this instance',
    );
  }
}

export function acquireFreshQuerySlot(maxConcurrent) {
  const parsedMax = Number(maxConcurrent);
  const maxFreshQueries = Number.isFinite(parsedMax)
    ? Math.max(1, parsedMax)
    : 5;

  if (activeFreshQueries >= maxFreshQueries) {
    throw new FDAError(
      429,
      'TooManyFreshQueries',
      `Too many concurrent fresh queries (limit ${maxFreshQueries})`,
    );
  }

  activeFreshQueries += 1;

  let released = false;
  return () => {
    if (released) {
      return;
    }

    released = true;
    activeFreshQueries = Math.max(0, activeFreshQueries - 1);
  };
}

export function getWindowDate(windowSize) {
  const now = new Date();

  const map = {
    day: () => now.setDate(now.getDate() - 1),
    week: () => now.setDate(now.getDate() - 7),
    month: () => now.setMonth(now.getMonth() - 1),
    year: () => now.setFullYear(now.getFullYear() - 1),
  };

  map[windowSize]?.();
  return map[windowSize] ? now : undefined;
}

export function processFetchSize(fetchSize) {
  const timeSize = fetchSize.split(' ');

  let unit;
  let amount;
  if (timeSize.length > 2 || timeSize.length === 0) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid time size: "${timeSize}".`,
    );
  } else if (timeSize.length === 1) {
    amount = 1;
    unit = timeSize[0];
  } else {
    amount = Number(timeSize[0]);
    unit = timeSize[1];
  }

  if (!Number.isInteger(amount)) {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid amount in time size: "${fetchSize}".`,
    );
  }
  if (typeof unit !== 'string' || unit.trim() === '') {
    throw new FDAError(
      400,
      'InvalidParam',
      `Invalid unit in time size: "${unit}".`,
    );
  }

  unit = unit.toLowerCase().replace(/s$/, '');
  return { unit, amount };
}

export function parsePeriod(text) {
  if (typeof text !== 'string') {
    return undefined;
  }

  let period;
  try {
    period = processFetchSize(text.trim());
  } catch {
    return undefined;
  }

  if (!VALID_WINDOW_FETCH_SIZES.includes(period.unit) || period.amount < 1) {
    return undefined;
  }

  return period;
}

export function shiftUTCDate(date, amount, unit) {
  if (unit !== 'month' && unit !== 'year') {
    return new Date(date.getTime() + amount * DURATION_UNITS_MS[unit]);
  }

  const result = new Date(date);
  const day = result.getUTCDate();
  result.setUTCDate(1);
  result.setUTCMonth(
    result.getUTCMonth() + (unit === 'year' ? amount * 12 : amount),
  );
  const lastDay = new Date(
    Date.UTC(result.getUTCFullYear(), result.getUTCMonth() + 1, 0),
  ).getUTCDate();
  result.setUTCDate(Math.min(day, lastDay));
  return result;
}

export function convertRefreshIntervalToMs(interval) {
  if (!interval || typeof interval !== 'string' || !interval.trim()) {
    return null;
  }

  const normalized = interval.trim().toLowerCase();

  // Parse human-readable Agenda format: "number unit"
  const match = /^(\d+)\s*(second|minute|hour|day|week|month|year)s?$/.exec(
    normalized,
  );
  if (match) {
    const [, quantity, unit] = match;
    const num = Number.parseInt(quantity, 10);
    return num * (DURATION_UNITS_MS[unit] || 0);
  }

  // Cron intervals
  const cronMs = cronToIntervalMs(interval);
  if (cronMs !== null) {
    return cronMs;
  }

  return null;
}

// Use UTC and sample a full calendar cycle to get the maximum gap between runs.
const CRON_SAMPLED_RUNS = 13;

function cronToIntervalMs(cron) {
  let interval;

  try {
    interval = CronExpressionParser.parse(cron, { tz: 'UTC' });
  } catch {
    return null;
  }

  if (!interval) {
    return null;
  }

  let previousRun = interval.next()?.getTime();
  if (!Number.isFinite(previousRun)) {
    return null;
  }

  let longestGap = null;
  for (let run = 1; run < CRON_SAMPLED_RUNS; run++) {
    const currentRun = interval.next()?.getTime();
    if (!Number.isFinite(currentRun)) {
      break;
    }

    longestGap = Math.max(longestGap ?? 0, currentRun - previousRun);
    previousRun = currentRun;
  }

  return longestGap;
}

export function stringifyCsvValue(value) {
  const normalizedValue = normalizeForSerialization(value);

  if (normalizedValue === null || normalizedValue === undefined) {
    return '';
  }

  if (typeof normalizedValue === 'object') {
    return JSON.stringify(normalizedValue);
  }

  return String(normalizedValue);
}

export async function writeTextChunk(res, text) {
  const ok = res.write(text);
  if (!ok) {
    await new Promise((resolve) => res.once('drain', resolve));
  }
}

export async function writeNdjsonLine(res, row) {
  await writeTextChunk(
    res,
    JSON.stringify(normalizeForSerialization(row)) + '\n',
  );
}

export async function writeCsvHeader(res, columnNames) {
  if (columnNames.length === 0) {
    return;
  }

  await writeTextChunk(
    res,
    columnNames.map((columnName) => escapeCsvValue(columnName)).join(',') +
      '\n',
  );
}

export function toRowObject(row, columnNames) {
  const rowObj = {};

  for (let i = 0; i < columnNames.length; i++) {
    rowObj[columnNames[i]] = row[i];
  }

  return rowObj;
}

export function escapeCsvValue(value) {
  const strValue = stringifyCsvValue(value);

  if (
    strValue.includes(',') ||
    strValue.includes('"') ||
    strValue.includes('\n') ||
    strValue.includes('\r')
  ) {
    return `"${strValue.replaceAll('"', '""')}"`;
  }

  return strValue;
}

/**
 * Parses a CSV buffer and returns headers and the original CSV content.
 * Uses csv-parse to robustly extract headers handling quotes and delimiters.
 */
function parseCsvBuffer(buffer) {
  const content = buffer.toString('utf-8');
  try {
    const records = csvParse(content, {
      bom: true,
      skip_empty_lines: true,
      relax_column_count: false,
      delimiter: [',', ';', '\t', '|'],
    });

    if (records.length === 0) {
      throw new Error('CSV file has no header row');
    }

    const headers = records[0].map((header) =>
      header !== null && header !== undefined ? String(header).trim() : '',
    );

    if (headers.every((header) => header === '')) {
      throw new Error('CSV header row is empty');
    }

    return { csvContent: content, headers };
  } catch (err) {
    throw new Error(`Invalid CSV format: ${err.message}`);
  }
}

function ensureBuffer(buffer) {
  if (Buffer.isBuffer(buffer)) {
    return buffer;
  }

  if (buffer instanceof ArrayBuffer || buffer instanceof Uint8Array) {
    return Buffer.from(buffer);
  }

  if (buffer && typeof buffer === 'object' && buffer.buffer) {
    return Buffer.from(buffer.buffer, buffer.byteOffset, buffer.byteLength);
  }

  return Buffer.from(buffer);
}

function getCellValue(cell) {
  if (!cell) {
    return '';
  }

  if (cell.v !== undefined) {
    return cell.v;
  }

  if (cell.w !== undefined) {
    return cell.w;
  }

  return '';
}

function readManualRow(sheet, rowIndex, decodedRange) {
  const row = [];
  let hasContent = false;

  for (let c = decodedRange.s.c; c <= decodedRange.e.c; c++) {
    const address = xlsx.utils.encode_cell({ r: rowIndex, c });
    const value = getCellValue(sheet[address]);

    if (value !== '' && value !== null && value !== undefined) {
      hasContent = true;
    }

    row.push(value !== null && value !== undefined ? String(value) : '');
  }

  return hasContent ? row : null;
}

function readSheetRows(sheet) {
  // Strategy 1: Standard read
  const rows = xlsx.utils.sheet_to_json(sheet, {
    header: 1,
    defval: '',
    blankrows: true,
    raw: true,
  });

  if (rows && rows.length > 0) {
    return rows;
  }

  // Strategy 2: Manual cell reading (fallback for complex sheets)
  const range = sheet['!ref'];
  if (!range) {
    return [];
  }

  const decodedRange = xlsx.utils.decode_range(range);
  const manualRows = [];

  for (let r = decodedRange.s.r; r <= decodedRange.e.r; r++) {
    const row = readManualRow(sheet, r, decodedRange);

    if (row) {
      manualRows.push(row);
    }
  }

  return manualRows;
}

function findHeaderRow(rows) {
  for (let i = 0; i < rows.length; i++) {
    const hasContent = rows[i].some(
      (cell) =>
        cell !== '' &&
        cell !== null &&
        cell !== undefined &&
        String(cell).trim() !== '',
    );
    if (hasContent) {
      return i;
    }
  }
  return -1;
}

function readWorkbook(fileBuffer) {
  try {
    return xlsx.read(fileBuffer, {
      type: 'buffer',
      cellDates: false,
      cellNF: false,
      cellText: false,
      raw: true,
    });
  } catch (error) {
    throw new Error(`Failed to read Excel file: ${error.message}`);
  }
}

function extractSheetsData(workbook) {
  const unifiedHeadersSet = new Set();
  const allSheetsData = [];

  for (const sheetName of workbook.SheetNames) {
    const sheet = workbook.Sheets[sheetName];

    const rows = readSheetRows(sheet);
    if (!rows.length) {
      continue;
    }

    const headerRowIndex = findHeaderRow(rows);
    if (headerRowIndex === -1) {
      continue;
    }

    const headers = rows[headerRowIndex].map((h) =>
      h !== '' && h !== null && h !== undefined ? String(h).trim() : '',
    );

    const validHeaders = headers.filter(Boolean);

    if (!validHeaders.length) {
      continue;
    }

    allSheetsData.push({
      headers,
      dataRows: rows.slice(headerRowIndex + 1),
    });

    validHeaders.forEach((h) => unifiedHeadersSet.add(h));
  }

  return {
    unifiedHeaders: [...unifiedHeadersSet],
    allSheetsData,
  };
}

function buildRows(unifiedHeaders, allSheetsData) {
  const allRows = [];

  for (const { headers, dataRows } of allSheetsData) {
    const headerMap = headers.map((h) =>
      h === '' ? -1 : unifiedHeaders.indexOf(h),
    );

    for (const row of dataRows) {
      const obj = buildRowObject(row, headerMap, unifiedHeaders);

      if (obj) {
        allRows.push(obj);
      }
    }
  }

  return allRows;
}

function buildRowObject(row, headerMap, unifiedHeaders) {
  const hasContent = row.some(
    (cell) =>
      cell !== '' &&
      cell !== null &&
      cell !== undefined &&
      String(cell).trim() !== '',
  );

  if (!hasContent) {
    return null;
  }

  const obj = {};
  let hasValues = false;

  const maxLen = Math.max(row.length, headerMap.length);

  for (let j = 0; j < maxLen; j++) {
    const unifiedIdx = j < headerMap.length ? headerMap[j] : -1;

    if (unifiedIdx === -1) {
      continue;
    }

    const value =
      j < row.length && row[j] !== '' && row[j] !== undefined && row[j] !== null
        ? row[j]
        : null;

    obj[unifiedHeaders[unifiedIdx]] = value;

    if (value !== null) {
      hasValues = true;
    }
  }

  return hasValues ? obj : null;
}

function buildCsv(unifiedHeaders, rows) {
  const csvRows = [unifiedHeaders.map(escapeCsvValue).join(',')];

  for (const row of rows) {
    csvRows.push(
      unifiedHeaders
        .map((header) => escapeCsvValue(row[header] ?? ''))
        .join(','),
    );
  }

  return csvRows.join('\n');
}

function parseXlsxBuffer(buffer) {
  const workbook = readWorkbook(ensureBuffer(buffer));

  if (!workbook.SheetNames.length) {
    throw new Error('XLSX file contains no sheets');
  }

  const { unifiedHeaders, allSheetsData } = extractSheetsData(workbook);

  if (!unifiedHeaders.length) {
    throw new Error('No headers found in any sheet');
  }

  const allRows = buildRows(unifiedHeaders, allSheetsData);

  if (!allRows.length) {
    throw new Error('No data rows found in any sheet');
  }

  return {
    csvContent: buildCsv(unifiedHeaders, allRows),
    headers: unifiedHeaders,
  };
}

export function parseUploadedFile(buffer, mimetype, originalname) {
  const fileBuffer = ensureBuffer(buffer);

  // Detect file type by magic bytes
  const isXlsxByMagic =
    fileBuffer.length >= 4 &&
    fileBuffer[0] === 0x50 &&
    fileBuffer[1] === 0x4b &&
    fileBuffer[2] === 0x03 &&
    fileBuffer[3] === 0x04;

  let csvContent;
  let headers;

  const isCsv = mimetype === 'text/csv' || /\.csv$/i.test(originalname);
  const isXls =
    /\.xls$/i.test(originalname) || mimetype === 'application/vnd.ms-excel';
  const isXlsx =
    /\.xlsx$/i.test(originalname) ||
    mimetype ===
      'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' ||
    isXlsxByMagic;

  if (isCsv) {
    const result = parseCsvBuffer(fileBuffer);
    csvContent = result.csvContent;
    headers = result.headers;
  } else if (isXls || isXlsx) {
    const result = parseXlsxBuffer(fileBuffer);
    csvContent = result.csvContent;
    headers = result.headers;
  } else {
    throw new FDAError(
      415,
      'UnsupportedMediaType',
      'Only CSV, XLS, or XLSX files are allowed',
    );
  }

  return { csvContent, headers };
}

export function stripTrailingSemicolons(query) {
  const trimmed = query.trimEnd();
  let end = trimmed.length;
  while (end > 0 && trimmed[end - 1] === ';') {
    end -= 1;
  }
  return end === trimmed.length ? query : trimmed.slice(0, end);
}

export function normalizeVisibility(visibility) {
  if (!VALID_VISIBILITIES_SET.has(visibility)) {
    throw new FDAError(
      400,
      'InvalidVisibility',
      `Visibility must be public or private (got ${JSON.stringify(visibility)})`,
    );
  }

  return visibility;
}

export function toFDAApiResponse(fda, { includeId }) {
  if (!fda) {
    return fda;
  }

  const response = { ...fda, ...getDownloadMetadata(fda) };
  const fdaId = response.fdaId;

  delete response._id;
  delete response._accessFlushes;
  delete response.fetchLock;
  delete response.fdaId;
  delete response.service;
  delete response.visibility;
  delete response.servicePath;
  delete response.downloadPolicy;

  if (!includeId) {
    return response;
  }

  return {
    id: fdaId,
    ...response,
  };
}

export function deleteTempFile(file) {
  if (!file?.path || !fs.existsSync(file.path)) {
    return;
  }

  try {
    fs.unlinkSync(file.path);
  } catch (error) {
    logger.warn(`Unable to delete temporary file ${file.path}`, error);
  }
}
