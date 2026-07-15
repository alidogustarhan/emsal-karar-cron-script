/**
 * failed-document-ids.json içindeki documentId'leri tekrar dener.
 * Başarılı olunca (veya detay zaten DB'deyse) o kaydı JSON listesinden siler.
 *
 *   npm run danistay:retry-failed
 *
 * Ortam: fetch-detay ile aynı (MONGO_URI, MONGO_DB, DANISTAY_DETAY_* vb.)
 */

import 'dotenv/config';
import fs from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import os from 'node:os';
import { createRequire } from 'node:module';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import axios from 'axios';
import { MongoClient } from 'mongodb';

const DETAIL_URL =
  process.env.DANISTAY_DETAIL_URL || 'https://bedesten.adalet.gov.tr/emsal-karar/getDocumentContent';

const REQUESTS_PER_SECOND = Math.max(1, Number(process.env.DANISTAY_DETAY_RPS) || 5);
const DELAY_MS = Math.floor(1000 / REQUESTS_PER_SECOND);
const CONCURRENCY = Math.max(
  1,
  Number(process.env.DANISTAY_RETRY_CONCURRENCY || process.env.DANISTAY_DETAY_CONCURRENCY) || 10
);
const REQUEST_TIMEOUT = Number(process.env.DANISTAY_DETAY_TIMEOUT_MS) || 60000;
/** API hatasında (429 dahil) tek istek; tekrar için env ile artırılabilir */
const MAX_RETRIES = Math.max(
  1,
  Number(process.env.DANISTAY_RETRY_MAX_RETRIES || process.env.DANISTAY_DETAY_MAX_RETRIES) || 1
);
const RETRY_DELAY_MS = Number(process.env.DANISTAY_DETAY_RETRY_DELAY_MS) || 3000;
/** 429 olunca tüm worker’lar bu süre kadar bekler (global throttle) */
const GLOBAL_429_WAIT_MS = Number(
  process.env.DANISTAY_RETRY_429_GLOBAL_MS || process.env.DANISTAY_DETAY_RETRY_429_DELAY_MS
) || 20000;
const RETRY_SERVICE_NULL_DELAY_MS =
  Number(process.env.DANISTAY_DETAY_RETRY_SERVICE_NULL_DELAY_MS) || 30000;
/** Sadece ilk N kaydı dene (test için); 0 = hepsi */
const LIMIT = Math.max(0, Number(process.env.DANISTAY_RETRY_LIMIT) || 0);

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const sourceName = process.env.DANISTAY_COLLECTION || 'danistay_karar_liste';
const detailName = process.env.DANISTAY_DETAY_COLLECTION || 'danistay_karar_detay';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const failedJsonPath =
  process.env.DANISTAY_DETAY_FAILED_JSON || path.join(__dirname, 'failed-document-ids.json');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let throttleUntilTs = 0;
const execFileAsync = promisify(execFile);
const require = createRequire(import.meta.url);
const pdfParse = require('pdf-parse/lib/pdf-parse.js');
const PDF_TO_HTML_MODE = String(process.env.DANISTAY_PDF_TO_HTML_MODE || 'auto').toLowerCase();

function decodeBase64ToUtf8(raw) {
  if (!raw || typeof raw !== 'string') return null;
  try {
    const buf = Buffer.from(raw, 'base64');
    if (!buf.length) return null;
    return buf.toString('utf8');
  } catch {
    return null;
  }
}

function escapeHtml(s) {
  return String(s || '').replace(/[&<>"]/g, (c) => {
    if (c === '&') return '&amp;';
    if (c === '<') return '&lt;';
    if (c === '>') return '&gt;';
    return '&quot;';
  });
}

function buildPdfHtmlWrapper({ documentId, mimeType, message }) {
  const safeId = String(documentId || '').replace(/[<>&"]/g, (c) => {
    if (c === '<') return '&lt;';
    if (c === '>') return '&gt;';
    if (c === '&') return '&amp;';
    return '&quot;';
  });
  const safeMime = String(mimeType || 'application/pdf').replace(/[<>&"]/g, (c) => {
    if (c === '<') return '&lt;';
    if (c === '>') return '&gt;';
    if (c === '&') return '&amp;';
    return '&quot;';
  });
  return `<!doctype html>
<html>
  <head><meta charset="utf-8"><title>Danistay PDF ${safeId}</title></head>
  <body>
    <h3>PDF içerik</h3>
    <p>documentId: <code>${safeId}</code></p>
    <p>mimeType: <code>${safeMime}</code></p>
    ${message ? `<p><b>Not:</b> ${escapeHtml(message)}</p>` : ''}
    <p>PDF base64 verisi DB'de <code>contentBase64</code> alanında tutuluyor.</p>
  </body>
</html>`;
}

async function pdfBufferToHtmlViaPdftohtml(pdfBuffer) {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'danistay-pdf-'));
  const inPath = path.join(dir, 'input.pdf');
  await fs.writeFile(inPath, pdfBuffer);
  try {
    const { stdout } = await execFileAsync('pdftohtml', ['-q', '-noframes', '-i', '-stdout', inPath], {
      maxBuffer: 50 * 1024 * 1024,
    });
    return String(stdout || '');
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
}

async function pdfBufferToHtmlViaPdfParse(pdfBuffer) {
  const r = await pdfParse(pdfBuffer);
  const text = String(r?.text || '').replace(/\u0000/g, '').trim();
  return `<!doctype html><html><head><meta charset="utf-8"></head><body><pre>${escapeHtml(
    text
  )}</pre></body></html>`;
}

async function pdfBase64ToHtml(base64) {
  if (!base64) return buildPdfHtmlWrapper({ documentId: null, mimeType: 'application/pdf', message: 'PDF boş' });
  const buf = Buffer.from(String(base64), 'base64');
  if (!buf.length) {
    return buildPdfHtmlWrapper({ documentId: null, mimeType: 'application/pdf', message: 'PDF decode edilemedi' });
  }

  if (PDF_TO_HTML_MODE === 'pdftohtml') return await pdfBufferToHtmlViaPdftohtml(buf);
  if (PDF_TO_HTML_MODE === 'pdf-parse') return await pdfBufferToHtmlViaPdfParse(buf);

  try {
    const html = await pdfBufferToHtmlViaPdftohtml(buf);
    if (html && html.includes('<html')) return html;
    return html || (await pdfBufferToHtmlViaPdfParse(buf));
  } catch {
    return await pdfBufferToHtmlViaPdfParse(buf);
  }
}

function isRateLimitLikeErrorMessage(msg) {
  const m = String(msg || '').toLowerCase();
  return (
    m.includes('http 429') ||
    m.includes('too many requests') ||
    m.includes('emsal-karar-service null') ||
    m.includes('gerçekleştirdiğiniz işlemde hata oluştu')
  );
}

async function awaitThrottleIfNeeded() {
  const now = Date.now();
  if (throttleUntilTs > now) {
    await sleep(throttleUntilTs - now);
  }
}

function isSuccess(data) {
  return data?.metadata?.FMTY === 'SUCCESS' && data?.data;
}

async function fetchDetail(documentId) {
  const payload = {
    data: { documentId: String(documentId) },
    applicationName: 'UyapMevzuat',
  };

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      await awaitThrottleIfNeeded();
      const r = await axios.post(DETAIL_URL, payload, {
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

      if (r.status === 429) throw new Error('HTTP 429');
      if (r.status !== 200 || !r.data || typeof r.data !== 'object') {
        throw new Error(`HTTP ${r.status} veya geçersiz JSON`);
      }
      if (!isSuccess(r.data)) {
        const msg = r.data?.metadata?.FMTE || r.data?.metadata?.FMU || 'API error';
        throw new Error(String(msg));
      }
      return r.data;
    } catch (e) {
      const last = attempt === MAX_RETRIES;
      console.warn('documentId=%s hata (deneme %d/%d): %s', documentId, attempt, MAX_RETRIES, e.message);
      const msg = String(e.message || '');
      const is429 = msg.includes('429');
      if (is429) {
        throttleUntilTs = Math.max(throttleUntilTs, Date.now() + GLOBAL_429_WAIT_MS);
        console.warn(
          '[429] Tum workerlar ~%d sn bekleyecek (documentId=%s)',
          Math.ceil(GLOBAL_429_WAIT_MS / 1000),
          documentId
        );
      }
      if (last) throw e;
      const isRateLimitLike = isRateLimitLikeErrorMessage(msg);
      const waitMs = is429
        ? GLOBAL_429_WAIT_MS
        : isRateLimitLike
          ? RETRY_SERVICE_NULL_DELAY_MS
          : RETRY_DELAY_MS;

      await sleep(waitMs);
    }
  }
}

async function loadFailedArray() {
  try {
    const raw = await fs.readFile(failedJsonPath, 'utf8');
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch (e) {
    if (e && e.code !== 'ENOENT') {
      console.warn('failed-document-ids.json okunamadi: %s', e.message);
    }
    return [];
  }
}

/** DB'de documentId bazen string bazen sayı olabiliyor; ikisiyle de ara. */
function detailDocumentIdFilter(documentId) {
  const s = String(documentId ?? '').trim();
  const n = Number(s);
  const isPlainIntString =
    s !== '' && !Number.isNaN(n) && Number.isFinite(n) && String(n) === s;
  if (isPlainIntString) {
    return { $or: [{ documentId: s }, { documentId: n }] };
  }
  return { documentId: s };
}

/**
 * Disk + bu oturumda silinen id'ler + kalan failedMap.
 * fetch-detay eşzamanlı çalışıyorsa diskte tekrar beliren id'leri successIds ile düşürürüz.
 */
async function flushFailedMap(failedMap, successIds) {
  const fromDisk = await loadFailedArray();
  const mergedMap = new Map();
  for (const it of fromDisk) {
    if (!it || it.documentId == null || String(it.documentId).trim() === '') continue;
    const k = String(it.documentId).trim();
    if (successIds.has(k)) continue;
    mergedMap.set(k, it);
  }
  for (const [k, v] of failedMap) {
    mergedMap.set(k, v);
  }
  const merged = [...mergedMap.values()].sort((a, b) => Number(a.index || 0) - Number(b.index || 0));
  const tmpPath = `${failedJsonPath}.tmp.${Date.now()}.${Math.random().toString(36).slice(2, 10)}`;
  await fs.writeFile(tmpPath, JSON.stringify(merged, null, 2), 'utf8');
  await fs.rename(tmpPath, failedJsonPath);
}

async function run() {
  console.log('Danıştay failed retry: %s', path.resolve(failedJsonPath));
  console.log('Paralellik=%d, limit=%s', CONCURRENCY, LIMIT || 'yok');
  console.log(
    'Not: fetch-detay aynı anda çalışıyorsa dosyayı o da yazar; mümkünse retry sırasında fetch-detay\'ı durdur.'
  );

  let rawList = await loadFailedArray();
  if (LIMIT > 0) rawList = rawList.slice(0, LIMIT);

  const failedMap = new Map();
  for (const it of rawList) {
    if (!it || it.documentId == null || String(it.documentId).trim() === '') continue;
    failedMap.set(String(it.documentId).trim(), it);
  }

  /** Bu çalıştırmada listeden düşürülen (başarılı) documentId anahtarları — fetch-detay tekrar ekleyemesin diye flush'ta kullanılır */
  const successIds = new Set();

  const total = failedMap.size;
  console.log('İşlenecek kayıt: %d', total);
  if (!total) {
    process.exit(0);
  }

  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(dbName);
  const sourceColl = db.collection(sourceName);
  const detailColl = db.collection(detailName);

  let ok = 0;
  let stillFailed = 0;
  let removedAlreadyInDb = 0;

  const entries = [...failedMap.values()];

  /** Paralel worker’larda aynı .tmp dosyasına çakışmayı önlemek için flush sıraya alınır */
  let flushChain = Promise.resolve();
  const flushSafe = async () => {
    flushChain = flushChain
      .catch(() => {})
      .then(() => flushFailedMap(failedMap, successIds));
    await flushChain;
  };

  const onSigint = async () => {
    try {
      await flushSafe();
    } catch (_) {
      /* ignore */
    } finally {
      process.exit(130);
    }
  };
  process.once('SIGINT', onSigint);

  async function processOne(entry) {
    const documentId = String(entry.documentId ?? '').trim();
    if (!documentId) return;

    try {
      const exists = await detailColl.findOne(detailDocumentIdFilter(documentId), {
        projection: { _id: 1 },
      });
      if (exists) {
        failedMap.delete(documentId);
        successIds.add(documentId);
        await flushSafe();
        removedAlreadyInDb++;
        console.log('[OK] %s — zaten DB\'de, listeden silindi', documentId);
        return;
      }

      const api = await fetchDetail(documentId);
      const c = api.data?.content || null;
      const mimeType = api.data?.mimeType || null;
      const mimeLower = mimeType ? String(mimeType).toLowerCase() : '';

      let contentHtml = null;
      if (mimeLower === 'application/pdf') {
        contentHtml = await pdfBase64ToHtml(c);
      } else {
        contentHtml = decodeBase64ToUtf8(c);
      }

      const src =
        (await sourceColl.findOne(detailDocumentIdFilter(documentId), {
          projection: { _id: 1, documentId: 1, itemTypeName: 1, kararTarihi: 1, kararNo: 1, esasNo: 1 },
        })) || {};

      const doc = {
        documentId,
        sourceListeId: src._id || null,
        itemTypeName: src.itemTypeName || 'DANISTAYKARAR',
        kararTarihi: src.kararTarihi || null,
        kararNo: src.kararNo || null,
        esasNo: src.esasNo || null,
        contentBase64: c,
        contentLength: c ? String(c).length : 0,
        mimeType,
        contentHtml,
        version: api.data?.version ?? null,
        metadata: api.metadata || null,
        _fetchedAt: new Date(),
      };

      try {
        const wr = await detailColl.updateOne(
          detailDocumentIdFilter(documentId),
          { $setOnInsert: doc },
          { upsert: true }
        );
        if (wr.upsertedCount > 0 || wr.matchedCount > 0) {
          failedMap.delete(documentId);
          successIds.add(documentId);
          await flushSafe();
          ok++;
          console.log('[OK] %s — kaydedildi, listeden silindi (%s)', documentId, mimeType || '?');
        }
      } catch (e) {
        if (String(e?.message || '').includes('E11000 duplicate key error')) {
          failedMap.delete(documentId);
          successIds.add(documentId);
          await flushSafe();
          ok++;
          console.log('[OK] %s — duplicate (başka worker yazdı), listeden silindi', documentId);
        } else {
          throw e;
        }
      }
    } catch (e) {
      stillFailed++;
      console.error('[FAIL] %s — %s', documentId, e.message);
    }

    if (DELAY_MS > 0) await sleep(DELAY_MS);
  }

  let idx = 0;
  async function worker() {
    while (idx < entries.length) {
      const my = idx++;
      const entry = entries[my];
      await processOne(entry);
    }
  }

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, entries.length) }, () => worker()));

  process.removeListener('SIGINT', onSigint);
  await flushSafe();

  console.log('\n--- Özet ---');
  console.log('Toplam denenen: %d', total);
  console.log('Başarılı (kaydedildi veya DB\'de vardı / listeden silindi): %d', ok + removedAlreadyInDb);
  console.log('Hâlâ başarısız: %d', stillFailed);
  console.log('Kalan listede: %d kayıt', failedMap.size);

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
