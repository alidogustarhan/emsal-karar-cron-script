/**
 * Yargıtay Kararları – Bedesten Emsal Karar API
 *
 * POST https://bedesten.adalet.gov.tr/emsal-karar/searchDocuments
 * itemTypeList: YARGITAYKARARI
 *
 * Başlangıç sayfası: YARGITAY_START_PAGE (veya YARGITAY_LIST_START_PAGE), varsayılan 1. Aynı documentId DB’de varsa yazılmaz (atlanır).
 * Hatalar: yargitay/general_failed.json (sayfa + payload)
 * Paralel worker; 429 olunca tüm workerlar bekler.
 *
 *   npm run yargitay
 *   node yargitay/genel.js
 *   YARGITAY_START_PAGE=16 node yargitay/genel.js   # sayfa 16 (start≈1500, pageSize=100)
 */

import 'dotenv/config';
import fs from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import axios from 'axios';
import { MongoClient } from 'mongodb';

const ITEM_TYPE = 'YARGITAYKARARI';

const API_URL =
  process.env.YARGITAY_LIST_SEARCH_URL ||
  process.env.YARGITAY_SEARCH_URL ||
  'https://bedesten.adalet.gov.tr/emsal-karar/searchDocuments';

const MAX_PAGE_SIZE = 100;
const PAGE_SIZE = Math.min(
  MAX_PAGE_SIZE,
  Math.max(1, Number(process.env.YARGITAY_PAGE_SIZE || process.env.YARGITAY_LIST_PAGE_SIZE) || 100)
);
const DELAY_MS = Number(process.env.YARGITAY_DELAY_MS || process.env.YARGITAY_LIST_DELAY_MS) || 250;
const REQUEST_TIMEOUT =
  Number(process.env.YARGITAY_TIMEOUT_MS || process.env.YARGITAY_LIST_TIMEOUT_MS) || 60000;
const CONCURRENCY = Math.max(
  1,
  Number(process.env.YARGITAY_CONCURRENCY || process.env.YARGITAY_LIST_CONCURRENCY) || 5
);
const START_PAGE_ENV = process.env.YARGITAY_START_PAGE || process.env.YARGITAY_LIST_START_PAGE;
const MAX_RETRIES = Math.max(1, Number(process.env.YARGITAY_MAX_RETRIES || process.env.YARGITAY_LIST_MAX_RETRIES) || 3);
const RETRY_DELAY_MS =
  Number(process.env.YARGITAY_RETRY_DELAY_MS || process.env.YARGITAY_LIST_RETRY_DELAY_MS) || 2000;
const RETRY_429_DELAY_MS =
  Number(process.env.YARGITAY_RETRY_429_DELAY_MS || process.env.YARGITAY_LIST_RETRY_429_DELAY_MS) ||
  30000;

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const GENERAL_FAILED_JSON =
  process.env.YARGITAY_GENERAL_FAILED_JSON ||
  process.env.YARGITAY_LIST_GENERAL_FAILED_JSON ||
  path.join(__dirname, 'general_failed.json');

const MAX_CONSECUTIVE_PAGE_FAILURES = Math.max(
  1,
  Number(process.env.YARGITAY_MAX_CONSECUTIVE_PAGE_FAILURES || process.env.YARGITAY_LIST_MAX_CONSECUTIVE_PAGE_FAILURES) ||
    20
);

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName =
  process.env.YARGITAY_LIST_COLLECTION ||
  process.env.YARGITAY_COLLECTION ||
  'yargitay_karar_liste';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let globalRateLimitUntil = 0;

async function loadGeneralFailed() {
  try {
    const raw = await fs.readFile(GENERAL_FAILED_JSON, 'utf8');
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch (_) {
    return [];
  }
}

let flushChain = Promise.resolve();
async function flushGeneralFailed(failedMap) {
  const arr = [...failedMap.values()].sort((a, b) => Number(a.pageNumber || 0) - Number(b.pageNumber || 0));
  flushChain = flushChain.catch(() => {}).then(() =>
    fs.writeFile(GENERAL_FAILED_JSON, JSON.stringify(arr, null, 2), 'utf8')
  );
  await flushChain;
}

function buildPayload(pageNumber) {
  return {
    data: {
      pageSize: PAGE_SIZE,
      pageNumber,
      itemTypeList: [ITEM_TYPE],
      phrase: '" "',
      sortFields: ['KARAR_TARIHI'],
      sortDirection: 'desc',
    },
    applicationName: 'UyapMevzuat',
    paging: true,
  };
}

async function fetchPage(pageNumber) {
  const body = buildPayload(pageNumber);
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const now = Date.now();
      if (globalRateLimitUntil > now) {
        await sleep(globalRateLimitUntil - now);
      }

      const r = await axios.post(API_URL, body, {
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
          'X-Requested-With': 'XMLHttpRequest',
          Referer: 'https://bedesten.adalet.gov.tr/',
          'User-Agent':
            'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        },
        timeout: REQUEST_TIMEOUT,
        validateStatus: () => true,
      });

      if (r.status === 429) {
        throw new Error('HTTP 429');
      }
      if (r.status !== 200 || !r.data || typeof r.data !== 'object') {
        throw new Error(`HTTP ${r.status} veya geçersiz JSON`);
      }
      if (r.data?.metadata?.FMTY === 'ERROR') {
        const msg = r.data?.metadata?.FMTE || r.data?.metadata?.FMU || 'API ERROR';
        throw new Error(String(msg));
      }
      if (r.data?.metadata?.FMTY && r.data.metadata.FMTY !== 'SUCCESS') {
        const msg = r.data.metadata.FMTE || r.data.metadata.FMU || 'API error';
        throw new Error(String(msg));
      }
      return r.data;
    } catch (e) {
      const last = attempt === MAX_RETRIES;
      console.warn('Sayfa %d hata (deneme %d/%d): %s', pageNumber, attempt, MAX_RETRIES, e.message);
      if (last) throw e;
      const is429 = String(e.message).includes('429');
      if (is429) {
        const until = Date.now() + RETRY_429_DELAY_MS;
        if (until > globalRateLimitUntil) globalRateLimitUntil = until;
        console.warn(
          '[429] Sayfa %d — tum workerlar %d sn bekleyecek.',
          pageNumber,
          Math.ceil(RETRY_429_DELAY_MS / 1000)
        );
      }
      await sleep(is429 ? RETRY_429_DELAY_MS : RETRY_DELAY_MS);
    }
  }
}

function normalizeDoc(row) {
  const documentId = String(row.documentId);
  return {
    documentId,
    itemTypeName: row?.itemType?.name ? String(row.itemType.name) : ITEM_TYPE,
    itemType: row.itemType || null,
    birimId: row.birimId ?? null,
    birimAdi: row.birimAdi ?? null,
    esasNoYil: row.esasNoYil ?? null,
    esasNoSira: row.esasNoSira ?? null,
    kararNoYil: row.kararNoYil ?? null,
    kararNoSira: row.kararNoSira ?? null,
    kararTuru: row.kararTuru ?? null,
    kararTarihi: row.kararTarihi ?? null,
    kararTarihiStr: row.kararTarihiStr ?? null,
    kesinlesmeDurumu: row.kesinlesmeDurumu ?? null,
    kararNo: row.kararNo ?? null,
    esasNo: row.esasNo ?? null,
    _source: 'bedesten.searchDocuments',
    _fetchedAt: new Date(),
  };
}

async function resolveStartPage(coll) {
  const parsed = Number(START_PAGE_ENV);
  if (Number.isFinite(parsed) && parsed > 0) {
    return Math.max(1, Math.floor(parsed));
  }

  const lastDoc = await coll
    .find({ _pageNumber: { $type: 'number' } }, { projection: { _pageNumber: 1 } })
    .sort({ _pageNumber: -1 })
    .limit(1)
    .next();

  const lastPage = Number(lastDoc?._pageNumber);
  if (Number.isFinite(lastPage) && lastPage > 0) {
    return Math.floor(lastPage) + 1;
  }

  return 1;
}

async function run() {
  console.log('Yargitay (%s) liste: pageSize=%d', ITEM_TYPE, PAGE_SIZE);
  console.log('MongoDB: %s / %s', dbName, collectionName);
  console.log('concurrency=%d; general_failed=%s\n', CONCURRENCY, path.resolve(GENERAL_FAILED_JSON));

  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(dbName);
  const coll = db.collection(collectionName);

  await coll.createIndex({ documentId: 1 }, { unique: true });
  await coll.createIndex({ itemTypeName: 1, kararTarihi: -1 });

  let total = null;
  let processed = 0;
  let inserted = 0;
  let skippedExisting = 0;
  let consecutivePageFailures = 0;

  const existingFailed = await loadGeneralFailed();
  const generalFailedMap = new Map();
  for (const e of existingFailed) {
    if (e && Number(e.pageNumber) > 0) generalFailedMap.set(Number(e.pageNumber), e);
  }

  const startPage = await resolveStartPage(coll);
  console.log('Ilk sayfa=%d (%s)\n', startPage, START_PAGE_ENV ? 'env' : 'db son sayfa + 1');

  let nextPage = startPage;
  let stopRequested = false;

  async function processPage(currentPage) {
    let res;
    try {
      res = await fetchPage(currentPage);
      consecutivePageFailures = 0;
    } catch (e) {
      consecutivePageFailures += 1;
      const msg = String(e?.message || 'unknown error');
      generalFailedMap.set(currentPage, {
        pageNumber: currentPage,
        pageSize: PAGE_SIZE,
        itemTypeList: [ITEM_TYPE],
        message: msg,
        payload: buildPayload(currentPage),
        at: new Date().toISOString(),
      });
      await flushGeneralFailed(generalFailedMap);
      console.error('Sayfa %d basarisiz — %s', currentPage, GENERAL_FAILED_JSON);
      if (consecutivePageFailures >= MAX_CONSECUTIVE_PAGE_FAILURES) {
        stopRequested = true;
        throw new Error(
          `Ardisik ${consecutivePageFailures} sayfa hatasi. Durduruldu. Son sayfa=${currentPage}`
        );
      }
      return;
    }

    const list = res?.data?.emsalKararList || [];
    const t = Number(res?.data?.total) || 0;
    const start = Number(res?.data?.start) || 0;

    if (total === null) {
      total = t;
      console.log('Toplam (API): %d\n', total);
    }

    if (!Array.isArray(list) || list.length === 0) {
      console.log('Sayfa bos: page=%d (start=%d)', currentPage, start);
      return;
    }

    const docs = [];
    for (const row of list) {
      if (!row || row.documentId == null) continue;
      const doc = normalizeDoc(row);
      doc._pageNumber = currentPage;
      docs.push(doc);
    }

    let pageInserted = 0;
    let pageSkipped = 0;
    if (docs.length) {
      const ids = docs.map((d) => d.documentId);
      const existing = await coll
        .find({ documentId: { $in: ids } }, { projection: { documentId: 1 } })
        .toArray();
      const existingSet = new Set(existing.map((d) => d.documentId));
      const newDocs = docs.filter((d) => !existingSet.has(d.documentId));
      pageSkipped = docs.length - newDocs.length;
      skippedExisting += pageSkipped;

      if (newDocs.length) {
        const r = await coll.insertMany(newDocs, { ordered: false });
        pageInserted = Object.keys(r.insertedIds || {}).length;
        inserted += pageInserted;
      }
    }

    processed += list.length;
    console.log(
      'page=%d start=%d -> %d kayit (yeni %d, atlanan %d) — kumulatif yeni %d / atlanan %d — ~%d / %d',
      currentPage,
      start,
      list.length,
      pageInserted,
      pageSkipped,
      inserted,
      skippedExisting,
      Math.min(start + list.length, total ?? 0),
      total ?? 0
    );

    if (total != null && start + list.length >= total) {
      stopRequested = true;
    }
  }

  async function worker() {
    while (!stopRequested) {
      const currentPage = nextPage++;
      if (total != null) {
        const estimatedStart = (currentPage - 1) * PAGE_SIZE;
        if (estimatedStart >= total) return;
      }
      await processPage(currentPage);
      if (DELAY_MS > 0) await sleep(DELAY_MS);
    }
  }

  await Promise.all(Array.from({ length: CONCURRENCY }, () => worker()));

  const count = await coll.countDocuments({ itemTypeName: ITEM_TYPE });
  console.log('\n--- Ozet ---');
  console.log('Toplam islenen (yaklasik): %d', processed);
  console.log('Koleksiyonda %s: %d', ITEM_TYPE, count);
  console.log('Yeni eklenen: %d | mevcut diye atlanan: %d', inserted, skippedExisting);
  console.log('Hatali sayfa kaydi: %d — %s', generalFailedMap.size, GENERAL_FAILED_JSON);

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
