/**
 * Resmi Gazete — genel tarih aralığı liste çekimi (Filter API)
 * POST https://resmigazete.gov.tr/Home/Filter (DataTables)
 * Varsayılan başlangıç: 2009-12-31 (sitede 01.01.2010–bugün aralığıyla aynı; API ~82558 kayıt)
 * Bitiş: bugün (yerel takvim), RESMIGAZETE_DATE_TO ile sabitlenebilir
 * MongoDB: resmi_gazete_liste — her API satırı ayrı doküman (birleştirme yok)
 *
 * Paralel: her worker farklı sayfa (start offset); 429 → tüm workerlar 20 sn bekler.
 * İstek şablonu + koşu özeti: resmi-gazete/filter-crawl-manifest.json
 */

import 'dotenv/config';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import axios from 'axios';
import { MongoClient } from 'mongodb';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MANIFEST_PATH =
  process.env.RESMIGAZETE_MANIFEST_JSON || path.join(__dirname, 'filter-crawl-manifest.json');

const FILTER_URL = process.env.RESMIGAZETE_FILTER_URL || 'https://resmigazete.gov.tr/Home/Filter';
const PAGE_SIZE = Math.min(500, Math.max(10, Number(process.env.RESMIGAZETE_PAGE_SIZE) || 100));
const CONCURRENCY = Math.max(1, Number(process.env.RESMIGAZETE_CONCURRENCY) || 8);
const REQUEST_TIMEOUT = Number(process.env.RESMIGAZETE_TIMEOUT_MS) || 60000;
const MAX_RETRIES = Math.max(1, Number(process.env.RESMIGAZETE_MAX_RETRIES) || 5);
const RETRY_DELAY_MS = Number(process.env.RESMIGAZETE_RETRY_DELAY_MS) || 5000;
const RETRY_429_DELAY_MS = Number(process.env.RESMIGAZETE_429_DELAY_MS) || 20000;

/** Site Filter ile aynı: 01.01.2010 dahil aralık için genelde bir gün öncesi gönderiliyor */
const DATE_FROM = process.env.RESMIGAZETE_DATE_FROM || '2009-12-31';
/** YYYY-MM-DD; boşsa bugün (yerel) */
const DATE_TO = process.env.RESMIGAZETE_DATE_TO || '';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName = process.env.RESMIGAZETE_COLLECTION || 'resmi_gazete_liste';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let globalThrottleUntil = 0;
let nextDraw = 1;

function todayYmdLocal() {
  const d = new Date();
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

async function awaitGlobalThrottle() {
  const now = Date.now();
  if (globalThrottleUntil > now) {
    const w = globalThrottleUntil - now;
    console.log('[WAIT] Global throttle %ds', Math.ceil(w / 1000));
    await sleep(w);
  }
}

function buildPayload(start, length, draw) {
  const genelbitistarihi = DATE_TO.trim() || todayYmdLocal();
  return {
    draw,
    columns: [
      { data: null, name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: 'kanunKararNo', name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: 'resmiGazeteTarihiFormatted', name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: 'resmiGazeteSayisi', name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: null, name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
    ],
    order: [],
    start,
    length,
    search: { value: '', regex: false },
    parameters: {
      searchtype: '1',
      genelaranacakkelime: '',
      genelbaslangictarihi: DATE_FROM,
      genelbitistarihi: genelbitistarihi,
      genelsayi: '',
      genelmevzuatsayisi: '',
      genelmukerrer: '',
      genelmevzuatturu: '',
      genelkurumkodu: '',
    },
  };
}

function yearFromRow(row) {
  const v = row.resmiGazeteTarihi;
  if (v == null) return null;
  if (typeof v === 'string') {
    const m = v.match(/^(\d{4})-/);
    if (m) return Number(m[1]);
  }
  if (v instanceof Date) return v.getUTCFullYear();
  return null;
}

async function fetchPage(start, length) {
  let lastErr = null;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      await awaitGlobalThrottle();
      const draw = nextDraw++;
      const body = buildPayload(start, length, draw);
      const { data, status } = await axios.post(FILTER_URL, body, {
        headers: {
          'Content-Type': 'application/json',
          Accept: 'application/json',
          'X-Requested-With': 'XMLHttpRequest',
          Referer: 'https://resmigazete.gov.tr/',
          'User-Agent':
            'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        },
        timeout: REQUEST_TIMEOUT,
        validateStatus: () => true,
      });

      if (status === 429) {
        globalThrottleUntil = Math.max(globalThrottleUntil, Date.now() + RETRY_429_DELAY_MS);
        console.warn(
          '[429] start=%d — tum workerlar ~%ds bekleyecek (deneme %d/%d)',
          start,
          Math.ceil(RETRY_429_DELAY_MS / 1000),
          attempt,
          MAX_RETRIES
        );
        await sleep(RETRY_429_DELAY_MS);
        lastErr = new Error('HTTP 429');
        if (attempt >= MAX_RETRIES) break;
        continue;
      }

      if (status !== 200 || !data || typeof data !== 'object') {
        throw new Error(`HTTP ${status} veya gecersiz yanit`);
      }
      return data;
    } catch (e) {
      lastErr = e;
      if (attempt >= MAX_RETRIES) break;
      await sleep(RETRY_DELAY_MS);
    }
  }
  throw lastErr;
}

/** API satırının tamamı + filtre meta + sayfa offseti (fetch-detay icin year) */
function rowsToDocuments(rows, filterMeta, now, apiPageStart) {
  return rows.map((row) => ({
    ...row,
    year: yearFromRow(row),
    filterGenelBaslangic: filterMeta.genelbaslangictarihi,
    filterGenelBitis: filterMeta.genelbitistarihi,
    apiPageStart,
    urlAbsolute: row.url ? new URL(row.url, 'https://resmigazete.gov.tr').href : null,
    _fetchedAt: now,
  }));
}

async function loadManifest() {
  try {
    const raw = await fs.readFile(MANIFEST_PATH, 'utf8');
    const j = JSON.parse(raw);
    return j && typeof j === 'object' ? j : { runs: [] };
  } catch {
    return { runs: [] };
  }
}

async function saveManifest(base, runSummary) {
  const prev = await loadManifest();
  const runs = Array.isArray(prev.runs) ? prev.runs : [];
  runs.push(runSummary);
  const out = {
    ...base,
    runs,
    lastRun: runSummary,
  };
  await fs.writeFile(MANIFEST_PATH, JSON.stringify(out, null, 2), 'utf8');
}

async function run() {
  const genelbitistarihi = DATE_TO.trim() || todayYmdLocal();
  const filterMeta = {
    genelbaslangictarihi: DATE_FROM,
    genelbitistarihi: genelbitistarihi,
  };

  console.log(
    'Resmi Gazete Filter: %s → %s, sayfa=%d, paralellik=%d, 429 bekleme=%dms',
    DATE_FROM,
    genelbitistarihi,
    PAGE_SIZE,
    CONCURRENCY,
    RETRY_429_DELAY_MS
  );
  console.log('MongoDB: %s / %s\n', dbName, collectionName);

  const examplePayload = buildPayload(0, PAGE_SIZE, 2);
  const manifestBase = {
    description:
      'Resmi Gazete /Home/Filter DataTables istegi — tarih araligi tek seferlik arsiv; site ayni filtreyi ileride farkli dondurebilir.',
    endpoint: FILTER_URL,
    method: 'POST',
    dateRange: { from: DATE_FROM, to: genelbitistarihi },
    pageSize: PAGE_SIZE,
    concurrency: CONCURRENCY,
    examplePayload,
  };

  const client = new MongoClient(mongoUri);
  await client.connect();
  const coll = client.db(dbName).collection(collectionName);

  const t0 = Date.now();
  const first = await fetchPage(0, PAGE_SIZE);
  const recordsTotal = Number(first.recordsTotal) || 0;
  const recordsFiltered = Number(first.recordsFiltered) || recordsTotal;
  console.log('API recordsTotal=%d recordsFiltered=%d\n', recordsTotal, recordsFiltered);

  const starts = [];
  for (let s = 0; s < recordsTotal; s += PAGE_SIZE) {
    starts.push(s);
  }
  if (starts.length === 0) {
    console.log('Kayit yok, cikiliyor.');
    await client.close();
    return;
  }

  let inserted = 0;
  const now0 = new Date();

  const firstRows = Array.isArray(first.data) ? first.data : [];
  if (firstRows.length) {
    const docs = rowsToDocuments(firstRows, filterMeta, now0, 0);
    const r0 = await coll.insertMany(docs, { ordered: false });
    const n = r0.insertedCount ?? docs.length;
    inserted += n;
    console.log(
      'start=0 … %d satir insert — ~%d / %d',
      n,
      Math.min(PAGE_SIZE, recordsTotal),
      recordsTotal
    );
  }

  let nextIx = 1;
  async function worker() {
    while (true) {
      const ix = nextIx++;
      if (ix >= starts.length) return;
      const start = starts[ix];
      try {
        const res = await fetchPage(start, PAGE_SIZE);
        const rows = Array.isArray(res.data) ? res.data : [];
        if (rows.length === 0) {
          console.warn('Bos sayfa start=%d', start);
          continue;
        }
        const docs = rowsToDocuments(rows, filterMeta, new Date(), start);
        const result = await coll.insertMany(docs, { ordered: false });
        const n = result.insertedCount ?? docs.length;
        inserted += n;
        console.log(
          'start=%d … %d satir insert — ~%d / %d',
          start,
          n,
          Math.min(start + rows.length, recordsTotal),
          recordsTotal
        );
      } catch (e) {
        console.error('start=%d HATA: %s', start, e.message || e);
        throw e;
      }
    }
  }

  const workers = Array.from({ length: Math.min(CONCURRENCY, Math.max(0, starts.length - 1)) }, () => worker());
  await Promise.all(workers);

  const ms = Date.now() - t0;
  const filterForCount = {
    filterGenelBaslangic: filterMeta.genelbaslangictarihi,
    filterGenelBitis: filterMeta.genelbitistarihi,
  };
  const totalColl = await coll.countDocuments(filterForCount);

  const runSummary = {
    completedAt: new Date().toISOString(),
    durationMs: ms,
    dateRange: filterMeta,
    recordsTotalApi: recordsTotal,
    recordsFilteredApi: recordsFiltered,
    mongoDocCountThisFilter: totalColl,
    pageSize: PAGE_SIZE,
    concurrency: CONCURRENCY,
    insertedCount: inserted,
  };
  await saveManifest(manifestBase, runSummary);

  console.log('\n--- Ozet ---');
  console.log('Sure: %ds', Math.round(ms / 1000));
  console.log('API recordsTotal (beklenen satir sayisi): %d', recordsTotal);
  console.log('MongoDB bu filtreyle dokuman sayisi: %d', totalColl);
  if (totalColl !== recordsTotal) {
    console.log(
      'UYARI: insert edilen (%d) ile API recordsTotal (%d) veya filtre sayimi (%d) uyusmuyor; eksik sayfa veya tekrar calistirma olabilir.',
      inserted,
      recordsTotal,
      totalColl
    );
  }
  console.log('insertMany toplam: %d satir', inserted);
  console.log('Manifest: %s', path.resolve(MANIFEST_PATH));

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
