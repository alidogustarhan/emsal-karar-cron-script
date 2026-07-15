/**
 * Danıştay Kararları – Bedesten Emsal Karar API
 *
 * POST https://bedesten.adalet.gov.tr/emsal-karar/searchDocuments
 * Payload:
 *  {
 *    data: { pageSize, pageNumber, itemTypeList:["DANISTAYKARAR"], phrase:"\" \"", sortFields:["KARAR_TARIHI"], sortDirection:"desc" },
 *    applicationName:"UyapMevzuat",
 *    paging:true
 *  }
 *
 * MongoDB: varsayılan koleksiyon `danistay_karar_liste`
 * Dedup: documentId unique
 */


//TO DO aynı veri var mı kontrolünü en son yapalım bunlara hash verelim birkaç parametresinden unique olarak sonra o hashi ayrı bir tabloya ekleylim hash varsa yeniden kaydetmesin bunu yeni sistemde yap. İlk başta da bir script çalışıtr var olan veriye baksın ve hashlerini tabloya atsın bir tane 


import 'dotenv/config';
import fs from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import axios from 'axios';
import { MongoClient } from 'mongodb';

const API_URL =
  process.env.DANISTAY_SEARCH_URL || 'https://bedesten.adalet.gov.tr/emsal-karar/searchDocuments';

const PAGE_SIZE = Math.min(100, Math.max(1, Number(process.env.DANISTAY_PAGE_SIZE) || 100));
const START_PAGE = Math.max(1, Number(process.env.DANISTAY_START_PAGE) || 1);
const DELAY_MS = Number(process.env.DANISTAY_DELAY_MS) || 250;
const REQUEST_TIMEOUT = Number(process.env.DANISTAY_TIMEOUT_MS) || 60000;
const CONCURRENCY = Math.max(1, Number(process.env.DANISTAY_CONCURRENCY) || 5);
const MAX_RETRIES = 3;
const RETRY_DELAY_MS = 2000;
const RETRY_429_DELAY_MS = Number(process.env.DANISTAY_RETRY_429_DELAY_MS) || 30000;
const MODE = (process.env.DANISTAY_MODE || 'new').toLowerCase(); // new | upsert
const RESUME = String(process.env.DANISTAY_RESUME || 'true').toLowerCase() !== 'false';
const stateCollectionName = process.env.DANISTAY_STATE_COLLECTION || 'danistay_sync_state';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FAILED_PAGES_JSON =
  process.env.DANISTAY_FAILED_PAGES_JSON || path.join(__dirname, 'failed-pages.json');
const MAX_CONSECUTIVE_PAGE_FAILURES = Math.max(
  1,
  Number(process.env.DANISTAY_MAX_CONSECUTIVE_PAGE_FAILURES) || 20
);

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName = process.env.DANISTAY_COLLECTION || 'danistay_karar_liste';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let globalRateLimitUntil = 0;

async function loadFailedPages() {
  try {
    const raw = await fs.readFile(FAILED_PAGES_JSON, 'utf8');
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch (_) {
    return [];
  }
}

async function flushFailedPages(failedMap) {
  const arr = [...failedMap.values()].sort(
    (a, b) => Number(a.pageNumber || 0) - Number(b.pageNumber || 0)
  );
  await fs.writeFile(FAILED_PAGES_JSON, JSON.stringify(arr, null, 2), 'utf8');
}

function buildPayload(pageNumber) {
  return {
    data: {
      pageSize: PAGE_SIZE,
      pageNumber,
      itemTypeList: ['DANISTAYKARAR'],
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
          '[429] Sayfa %d 429 aldi. Tum workerlar %d sn bekleyecek.',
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
    itemTypeName: row?.itemType?.name ? String(row.itemType.name) : 'DANISTAYKARAR',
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

async function run() {
  console.log('Danıştay karar liste: pageSize=%d', PAGE_SIZE);
  console.log('MongoDB: %s / %s', dbName, collectionName);
  console.log(
    'Mod=%s, resume=%s, concurrency=%d\n',
    MODE,
    RESUME,
    CONCURRENCY
  );

  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(dbName);
  const coll = db.collection(collectionName);
  const stateColl = db.collection(stateCollectionName);

  // Index: tekrar çalıştırınca hızlı dedup
  await coll.createIndex({ documentId: 1 }, { unique: true });
  await coll.createIndex({ itemTypeName: 1, kararTarihi: -1 });

  let pageNumber = START_PAGE;
  if (RESUME) {
    const state = await stateColl.findOne({ key: 'DANISTAYKARAR' });
    console.log(
      '[RESUME] stateColl=%s key=DANISTAYKARAR found=%s startPage=%d lastSuccessPage=%s',
      stateCollectionName,
      state ? 'yes' : 'no',
      START_PAGE,
      state?.lastSuccessPage ?? '-'
    );
    if (state?.lastSuccessPage && Number(state.lastSuccessPage) >= START_PAGE) {
      pageNumber = Number(state.lastSuccessPage) + 1;
      console.log('[RESUME] Devam ediliyor: page=%d', pageNumber);
    } else {
      console.log('[RESUME] State kullanılamadı, START_PAGE kullanılacak: page=%d', pageNumber);
    }
  } else {
    console.log('[RESUME] Kapalı (DANISTAY_RESUME=false), START_PAGE kullanılacak: page=%d', pageNumber);
  }
  let total = null;
  let processed = 0;
  let inserted = 0;
  let skippedExisting = 0;
  let consecutivePageFailures = 0;
  const failedPages = await loadFailedPages();
  const failedPageMap = new Map();
  for (const fp of failedPages) {
    if (fp && Number(fp.pageNumber) > 0) {
      failedPageMap.set(Number(fp.pageNumber), fp);
    }
  }

  let nextPage = pageNumber;
  let stopRequested = false;
  let maxSuccessPage = pageNumber - 1;

  async function processPage(currentPage) {
    let res;
    try {
      res = await fetchPage(currentPage);
      consecutivePageFailures = 0;
    } catch (e) {
      consecutivePageFailures += 1;
      const msg = String(e?.message || 'unknown error');
      failedPageMap.set(currentPage, {
        pageNumber: currentPage,
        pageSize: PAGE_SIZE,
        mode: MODE,
        message: msg,
        at: new Date().toISOString(),
      });
      await flushFailedPages(failedPageMap);
      console.error('Sayfa %d tamamen basarisiz. JSONa yazildi: %s', currentPage, FAILED_PAGES_JSON);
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
      console.log('Sayfa boş: page=%d (start=%d), worker duruyor.', currentPage, start);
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
      'page=%d start=%d -> %d kayıt (sayfa yeni %d, sayfa atlanan %d) — kumulatif yeni %d / atlanan %d — ~%d / %d',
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

    if (currentPage > maxSuccessPage) maxSuccessPage = currentPage;
    await stateColl.updateOne(
      { key: 'DANISTAYKARAR' },
      {
        $set: {
          key: 'DANISTAYKARAR',
          lastSuccessPage: maxSuccessPage,
          lastStart: start,
          total,
          mode: MODE,
          updatedAt: new Date(),
        },
      },
      { upsert: true }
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

  const count = await coll.countDocuments({ itemTypeName: 'DANISTAYKARAR' });
  console.log('\n--- Özet ---');
  console.log('Toplam işlenen (yaklaşık): %d', processed);
  console.log('Koleksiyonda DANISTAYKARAR: %d', count);
  console.log('Yeni eklenen: %d | mevcut diye atlanan: %d', inserted, skippedExisting);
  console.log('Basarisiz sayfa sayisi (JSON): %d', failedPageMap.size);
  console.log('Basarisiz sayfalar dosyasi: %s', FAILED_PAGES_JSON);

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});

