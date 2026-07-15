/**
 * Kanun Yararına Bozma Karar Detay
 *
 * Kaynak: kyb_karar_liste (documentId)
 * API:    POST https://bedesten.adalet.gov.tr/emsal-karar/getDocumentContent
 * Hedef:  kyb_karar_detay
 *
 * - Detay DB'de varsa atla; kaldığı yer: kyb_detay_sync_state (lastSuccessIndex)
 * - Paralel worker; 429 olunca tüm workerlar global bekler
 * - Hatalar: kanun_yararına_bozma/detail_failed.json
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
  process.env.KYB_DETAIL_URL ||
  process.env.KANUN_YARARINA_BOZMA_DETAIL_URL ||
  'https://bedesten.adalet.gov.tr/emsal-karar/getDocumentContent';

const REQUESTS_PER_SECOND = Math.max(
  1,
  Number(process.env.KYB_DETAY_RPS || process.env.KANUN_YARARINA_BOZMA_DETAY_RPS) || 5
);
const DELAY_MS = Math.floor(1000 / REQUESTS_PER_SECOND);
const CONCURRENCY = Math.max(
  1,
  Number(process.env.KYB_DETAY_CONCURRENCY || process.env.KANUN_YARARINA_BOZMA_DETAY_CONCURRENCY) || 15
);
const REQUEST_TIMEOUT =
  Number(process.env.KYB_DETAY_TIMEOUT_MS || process.env.KANUN_YARARINA_BOZMA_DETAY_TIMEOUT_MS) || 60000;
const MAX_RETRIES = Math.max(
  1,
  Number(process.env.KYB_DETAY_MAX_RETRIES || process.env.KANUN_YARARINA_BOZMA_DETAY_MAX_RETRIES) || 3
);
const RETRY_DELAY_MS =
  Number(process.env.KYB_DETAY_RETRY_DELAY_MS || process.env.KANUN_YARARINA_BOZMA_DETAY_RETRY_DELAY_MS) || 3000;
const RETRY_429_DELAY_MS =
  Number(
    process.env.KYB_DETAY_RETRY_429_DELAY_MS || process.env.KANUN_YARARINA_BOZMA_DETAY_RETRY_429_DELAY_MS
  ) || 20000;
const RETRY_SERVICE_NULL_DELAY_MS =
  Number(
    process.env.KYB_DETAY_RETRY_SERVICE_NULL_DELAY_MS ||
      process.env.KANUN_YARARINA_BOZMA_DETAY_RETRY_SERVICE_NULL_DELAY_MS
  ) || 30000;
const START_INDEX = Math.max(
  0,
  Number(process.env.KYB_DETAY_START_INDEX || process.env.KANUN_YARARINA_BOZMA_DETAY_START_INDEX) || 0
);
const RESUME = String(
  process.env.KYB_DETAY_RESUME ?? process.env.KANUN_YARARINA_BOZMA_DETAY_RESUME ?? 'true'
).toLowerCase() !== 'false';

const STATE_KEY = 'KYB_KARAR_DETAY';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const sourceName =
  process.env.KYB_COLLECTION || process.env.KANUN_YARARINA_BOZMA_COLLECTION || 'kyb_karar_liste';
const detailName =
  process.env.KYB_DETAY_COLLECTION || process.env.KANUN_YARARINA_BOZMA_DETAY_COLLECTION || 'kyb_karar_detay';
const stateName =
  process.env.KYB_DETAY_STATE_COLLECTION ||
  process.env.KANUN_YARARINA_BOZMA_DETAY_STATE_COLLECTION ||
  'kyb_detay_sync_state';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const failedJsonPath =
  process.env.KYB_DETAY_FAILED_JSON ||
  process.env.KANUN_YARARINA_BOZMA_DETAY_FAILED_JSON ||
  path.join(__dirname, 'detail_failed.json');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let throttleUntilTs = 0;
const execFileAsync = promisify(execFile);
const require = createRequire(import.meta.url);
const pdfParse = require('pdf-parse/lib/pdf-parse.js');
const PDF_TO_HTML_MODE = String(
  process.env.KYB_PDF_TO_HTML_MODE || process.env.KANUN_YARARINA_BOZMA_PDF_TO_HTML_MODE || 'auto'
).toLowerCase();

const DEFAULT_ITEM_TYPE = 'KYB';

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
  <head><meta charset="utf-8"><title>KYB PDF ${safeId}</title></head>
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
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'kyb-pdf-'));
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

async function readFailedJsonFromDisk() {
  try {
    const raw = await fs.readFile(failedJsonPath, 'utf8');
    const arr = JSON.parse(raw);
    if (!Array.isArray(arr)) return [];
    return arr;
  } catch (e) {
    if (e && e.code !== 'ENOENT') {
      console.warn('detail_failed.json okunamadi: %s — yedek kopyalaniyor', e.message);
      try {
        await fs.copyFile(failedJsonPath, `${failedJsonPath}.corrupt.${Date.now()}`);
      } catch (_) {
        /* ignore */
      }
    }
    return [];
  }
}

async function loadFailedList() {
  return readFailedJsonFromDisk();
}

async function ensureFailedFileExists() {
  try {
    await fs.access(failedJsonPath);
  } catch (_) {
    await fs.writeFile(failedJsonPath, '[]\n', 'utf8');
  }
}

function isSuccess(data) {
  return data?.metadata?.FMTY === 'SUCCESS' && data?.data;
}

async function fetchDetail(documentId, onAttemptError) {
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
      if (onAttemptError) {
        await onAttemptError({
          documentId,
          attempt,
          maxRetries: MAX_RETRIES,
          message: String(e.message || 'unknown error'),
          isFinal: last,
        });
      }
      if (last) throw e;
      const msg = String(e.message || '');
      const is429 = msg.includes('429');
      const isRateLimitLike = isRateLimitLikeErrorMessage(msg);
      const waitMs = is429
        ? RETRY_429_DELAY_MS
        : isRateLimitLike
          ? RETRY_SERVICE_NULL_DELAY_MS
          : RETRY_DELAY_MS;

      if (is429) {
        throttleUntilTs = Math.max(throttleUntilTs, Date.now() + RETRY_429_DELAY_MS);
        console.warn(
          '[429] documentId=%s — tum workerlar ~%d sn bekleyecek',
          documentId,
          Math.ceil(RETRY_429_DELAY_MS / 1000)
        );
      }

      await sleep(waitMs);
    }
  }
}

async function run() {
  console.log('KYB detay: %s -> %s', sourceName, detailName);
  console.log(
    'Hiz: %d req/s (%d ms), paralellik=%d, 429 bekleme=%d ms, resume=%s',
    REQUESTS_PER_SECOND,
    DELAY_MS,
    CONCURRENCY,
    RETRY_429_DELAY_MS,
    RESUME
  );
  console.log('State: %s key=%s | failed JSON: %s\n', stateName, STATE_KEY, path.resolve(failedJsonPath));
  await ensureFailedFileExists();

  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(dbName);
  const sourceColl = db.collection(sourceName);
  const detailColl = db.collection(detailName);
  const stateColl = db.collection(stateName);

  await detailColl.createIndex({ documentId: 1 }, { unique: true });
  await stateColl.createIndex({ key: 1 }, { unique: true });

  const totalSource = await sourceColl.countDocuments({});

  let startIndex = START_INDEX;
  if (RESUME) {
    const st = await stateColl.findOne({ key: STATE_KEY });
    console.log(
      '[RESUME] state found=%s lastSuccessIndex=%s startIndex env=%d',
      st ? 'yes' : 'no',
      st?.lastSuccessIndex ?? '-',
      START_INDEX
    );
    if (st?.lastSuccessIndex != null && Number(st.lastSuccessIndex) >= START_INDEX) {
      startIndex = Number(st.lastSuccessIndex) + 1;
      console.log('[RESUME] Devam: index=%d (siradaki kayit)', startIndex);
    }
  } else {
    console.log('[RESUME] Kapali — index %d’den baslaniyor', START_INDEX);
  }
  console.log('Toplam kaynak: %d | Baslangic indeksi: %d', totalSource, startIndex);

  const cursor = sourceColl
    .find({}, { projection: { _id: 1, documentId: 1, itemTypeName: 1, kararTarihi: 1, kararNo: 1, esasNo: 1 } })
    .sort({ _id: 1 })
    .skip(startIndex);

  let saved = 0;
  let skipped = 0;
  let failed = 0;
  let i = startIndex - 1;
  let maxDoneIndex = startIndex - 1;
  const existingFailed = await loadFailedList();
  const failedMap = new Map();
  for (const it of existingFailed) {
    if (it && it.documentId) failedMap.set(String(it.documentId).trim(), it);
  }

  let writeQueue = Promise.resolve();
  const flushFailed = async () => {
    const fromDisk = await readFailedJsonFromDisk();
    const mergedMap = new Map();
    for (const it of fromDisk) {
      if (it && it.documentId) mergedMap.set(String(it.documentId).trim(), it);
    }
    for (const [k, v] of failedMap) {
      mergedMap.set(k, v);
    }
    const merged = [...mergedMap.values()].sort(
      (a, b) => Number(a.index || 0) - Number(b.index || 0)
    );
    const tmpPath = `${failedJsonPath}.tmp.${Date.now()}.${Math.random().toString(36).slice(2, 10)}`;
    writeQueue = writeQueue.catch(() => {}).then(async () => {
      await fs.writeFile(tmpPath, JSON.stringify(merged, null, 2), 'utf8');
      await fs.rename(tmpPath, failedJsonPath);
    });
    await writeQueue;
  };

  const onSigint = async () => {
    try {
      await flushFailed();
    } catch (_) {
      /* ignore */
    } finally {
      process.exit(130);
    }
  };
  process.once('SIGINT', onSigint);

  async function processOne(src, idx) {
    const documentId = String(src.documentId ?? '').trim();
    if (!documentId) {
      failed++;
      return;
    }

    if (failedMap.has(documentId)) {
      skipped++;
      if (skipped <= 5 || (idx + 1) % 500 === 0) {
        console.log('[%d/%d] %s — detail_failed listesinde, atlandi', idx + 1, totalSource, documentId);
      }
      return;
    }

    try {
      const exists = await detailColl.findOne({ documentId }, { projection: { _id: 1 } });
      if (exists) {
        skipped++;
        if (skipped <= 5 || (idx + 1) % 500 === 0) {
          console.log('[%d/%d] %s — DB detay var, atlandi', idx + 1, totalSource, documentId);
        }
        return;
      }

      const api = await fetchDetail(documentId, async (attemptErr) => {
        if (!failedMap.has(documentId)) {
          failedMap.set(documentId, {
            documentId,
            index: idx + 1,
            attempt: attemptErr.attempt,
            maxRetries: attemptErr.maxRetries,
            message: attemptErr.message,
            status: attemptErr.isFinal ? 'final_failed' : 'retrying',
            at: new Date().toISOString(),
          });
          await flushFailed();
        }
      });
      const c = api.data?.content || null;
      const mimeType = api.data?.mimeType || null;
      const mimeLower = mimeType ? String(mimeType).toLowerCase() : '';

      let contentHtml = null;
      if (mimeLower === 'application/pdf') {
        contentHtml = await pdfBase64ToHtml(c);
      } else {
        contentHtml = decodeBase64ToUtf8(c);
      }

      const doc = {
        documentId,
        sourceListeId: src._id,
        itemTypeName: src.itemTypeName || DEFAULT_ITEM_TYPE,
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

      const wr = await detailColl.updateOne(
        { documentId },
        { $setOnInsert: doc },
        { upsert: true }
      );
      if (wr.upsertedCount > 0) {
        saved++;
        console.log('[%d/%d] %s — kaydedildi (%s)', idx + 1, totalSource, documentId, mimeType || 'unknown');
      } else {
        skipped++;
        if (skipped <= 5 || (idx + 1) % 500 === 0) {
          console.log('[%d/%d] %s — zaten var, atlandi', idx + 1, totalSource, documentId);
        }
      }
    } catch (e) {
      if (String(e?.message || '').includes('E11000 duplicate key error')) {
        skipped++;
        console.log('[%d/%d] %s — duplicate (atlandi)', idx + 1, totalSource, documentId);
        return;
      }
      failed++;
      console.error('[%d/%d] %s — HATA: %s', idx + 1, totalSource, documentId, e.message);
      if (!failedMap.has(documentId)) {
        failedMap.set(documentId, {
          documentId,
          index: idx + 1,
          attempt: MAX_RETRIES,
          maxRetries: MAX_RETRIES,
          message: String(e.message || 'unknown error'),
          status: 'final_failed',
          at: new Date().toISOString(),
        });
        await flushFailed();
      }
    }

    if (DELAY_MS > 0) await sleep(DELAY_MS);
  }

  const inFlight = new Set();
  for await (const src of cursor) {
    i += 1;
    const idx = i;
    const p = (async () => {
      await processOne(src, idx);
      if (idx > maxDoneIndex) maxDoneIndex = idx;
    })()
      .catch(() => {})
      .finally(() => inFlight.delete(p));
    inFlight.add(p);

    if (inFlight.size >= CONCURRENCY) {
      await Promise.race(inFlight);
      await stateColl.updateOne(
        { key: STATE_KEY },
        {
          $set: {
            key: STATE_KEY,
            lastSuccessIndex: maxDoneIndex,
            updatedAt: new Date(),
          },
        },
        { upsert: true }
      );
    }
  }

  await Promise.all(inFlight);
  await stateColl.updateOne(
    { key: STATE_KEY },
    {
      $set: {
        key: STATE_KEY,
        lastSuccessIndex: maxDoneIndex,
        updatedAt: new Date(),
      },
    },
    { upsert: true }
  );

  await flushFailed();
  process.removeListener('SIGINT', onSigint);

  console.log('\n--- KYB detay ozet ---');
  console.log('Toplam kaynak: %d', totalSource);
  console.log('Yeni kaydedilen: %d', saved);
  console.log('Atlanan: %d', skipped);
  console.log('Hata: %d', failed);
  if (failedMap.size) {
    console.log('Hata listesi: %s (%d kayit)', failedJsonPath, failedMap.size);
  }

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
