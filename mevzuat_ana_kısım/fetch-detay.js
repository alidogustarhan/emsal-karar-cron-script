import 'dotenv/config';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import axios from 'axios';
import * as cheerio from 'cheerio';
import { MongoClient, ObjectId } from 'mongodb';

const REQUEST_TIMEOUT_MS = Math.max(5000, Number(process.env.MEVZUAT_ANA_DETAY_TIMEOUT_MS || 120000) || 120000);
const CONCURRENCY = Math.max(1, Number(process.env.MEVZUAT_ANA_DETAY_CONCURRENCY || 8) || 8);
const DELAY_MS = Math.max(0, Number(process.env.MEVZUAT_ANA_DETAY_DELAY_MS || 200) || 200);
const MAX_RETRIES = Math.max(1, Number(process.env.MEVZUAT_ANA_DETAY_MAX_RETRIES || 8) || 8);
const RETRY_DELAY_MS = Math.max(500, Number(process.env.MEVZUAT_ANA_DETAY_RETRY_DELAY_MS || 3000) || 3000);
const RETRY_429_DELAY_MS = Math.max(1000, Number(process.env.MEVZUAT_ANA_DETAY_429_DELAY_MS || 20000) || 20000);
const FORCE = String(process.env.MEVZUAT_ANA_DETAY_FORCE || 'false') === 'true';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const listeCollName = process.env.MEVZUAT_ANA_COLLECTION || 'mevzuat_liste_2';
const detayCollName = process.env.MEVZUAT_ANA_DETAY_COLLECTION || 'mevzuat_liste_2_detay';

const BASE_URL = 'https://www.mevzuat.gov.tr/';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FAILED_JSON = process.env.MEVZUAT_ANA_DETAY_FAILED_JSON || path.join(__dirname, 'failed-detay.json');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const throttleRef = { until: 0 };

const http = axios.create({
  timeout: REQUEST_TIMEOUT_MS,
  validateStatus: () => true,
  headers: {
    Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'User-Agent':
      'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
  },
});

function isPdfUrl(url) {
  const val = String(url || '').toLowerCase();
  return val.endsWith('.pdf') || val.includes('/mevzuatmetin/');
}

function isMevzuatPathUrl(url) {
  const val = String(url || '').trim().toLowerCase();
  return val.startsWith('mevzuat?');
}

function toAbsoluteUrl(url) {
  return new URL(String(url || '').trim(), BASE_URL).href;
}

function extractResmiGazeteInfo(html) {
  const text = String(html || '').replace(/\s+/g, ' ');
  const m = text.match(/Resm[îi]\s*Gazete\s*Tarihi:\s*([0-9]{2}\.[0-9]{2}\.[0-9]{4})\s*Resm[îi]\s*Gazete\s*Say[ıi]s[ıi]:\s*([^<\n\r]+)/i);
  if (!m) {
    return { resmiGazeteTarihi: null, resmiGazeteSayisi: null };
  }
  return {
    resmiGazeteTarihi: String(m[1]).trim(),
    resmiGazeteSayisi: String(m[2]).trim(),
  };
}

function extractIframeSrc(html) {
  const $ = cheerio.load(String(html || ''));
  const src = $('#mevzuatDetayIframe').attr('src') || $('iframe').first().attr('src') || null;
  return src ? new URL(src, BASE_URL).href : null;
}

function extractWordSection1(iframeHtml) {
  const $ = cheerio.load(String(iframeHtml || ''));
  const section = $('.WordSection1').first();
  if (!section || section.length === 0) return null;
  const outer = $.html(section);
  return typeof outer === 'string' ? outer.trim() : null;
}

async function loadFailed() {
  try {
    const raw = await fs.readFile(FAILED_JSON, 'utf8');
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

async function appendFailed(list, entry) {
  list.push(entry);
  await fs.writeFile(FAILED_JSON, JSON.stringify(list, null, 2), 'utf8');
}

async function fetchHtmlWithRetry(urlAbsolute) {
  let lastErr = null;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const now = Date.now();
      if (throttleRef.until > now) {
        await sleep(throttleRef.until - now);
      }

      const res = await http.get(urlAbsolute);
      if (res.status === 429) {
        throw new Error('HTTP 429');
      }
      if (res.status !== 200 || typeof res.data !== 'string') {
        throw new Error(`HTTP ${res.status} veya gecersiz HTML`);
      }
      return res.data;
    } catch (err) {
      lastErr = err;
      if (attempt >= MAX_RETRIES) break;
      const is429 = String(err?.message || '').includes('429');
      if (is429) {
        const until = Date.now() + RETRY_429_DELAY_MS;
        if (until > throttleRef.until) throttleRef.until = until;
        await sleep(RETRY_429_DELAY_MS);
      } else {
        await sleep(RETRY_DELAY_MS);
      }
    }
  }
  throw lastErr;
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();

  const db = client.db(dbName);
  const listeColl = db.collection(listeCollName);
  const detayColl = db.collection(detayCollName);
  await detayColl.createIndex({ mevzuatListeId: 1 }, { unique: true });
  await detayColl.createIndex({ urlAbsolute: 1 });

  const failedList = await loadFailed();
  const sourceDocs = await listeColl
    .find(
      { url: { $exists: true, $type: 'string', $ne: '' } },
      { projection: { _id: 1, url: 1, type: 1, mevzuatNo: 1, mevzuatTur: 1, mevzuatTertip: 1, mevAdi: 1 } }
    )
    .toArray();

  let index = 0;
  let inserted = 0;
  let skippedExisting = 0;
  let skippedPdf = 0;
  let skippedNotMevzuatPath = 0;
  let failed = 0;

  async function worker() {
    while (true) {
      const i = index++;
      if (i >= sourceDocs.length) return;
      const doc = sourceDocs[i];
      const mevzuatListeId = doc._id instanceof ObjectId ? doc._id : new ObjectId(String(doc._id));
      const rawUrl = String(doc.url || '').trim();

      if (isPdfUrl(rawUrl)) {
        skippedPdf++;
        continue;
      }
      if (!isMevzuatPathUrl(rawUrl)) {
        skippedNotMevzuatPath++;
        continue;
      }

      const urlAbsolute = toAbsoluteUrl(rawUrl);
      const existing = await detayColl.findOne({ mevzuatListeId }, { projection: { _id: 1 } });
      if (existing && !FORCE) {
        skippedExisting++;
        continue;
      }

      try {
        const html = await fetchHtmlWithRetry(urlAbsolute);
        const { resmiGazeteTarihi, resmiGazeteSayisi } = extractResmiGazeteInfo(html);
        const iframeUrl = extractIframeSrc(html);
        let iframeHtml = null;
        let wordSection1Html = null;
        if (iframeUrl) {
          iframeHtml = await fetchHtmlWithRetry(iframeUrl);
          wordSection1Html = extractWordSection1(iframeHtml);
        }

        await detayColl.updateOne(
          { mevzuatListeId },
          {
            $set: {
              mevzuatListeId,
              mevzuatListeIdStr: String(mevzuatListeId),
              url: rawUrl,
              urlAbsolute,
              type: doc.type ?? null,
              mevzuatNo: doc.mevzuatNo ?? null,
              mevzuatTur: doc.mevzuatTur ?? null,
              mevzuatTertip: doc.mevzuatTertip ?? null,
              mevAdi: doc.mevAdi ?? null,
              resmiGazeteTarihi,
              resmiGazeteSayisi,
              iframeUrl,
              detailHtml: wordSection1Html, // WordSection1 icerigi
              _fetchedAt: new Date(),
            },
            $unset: {
              html: '',
              iframeHtml: '',
            },
          },
          { upsert: true }
        );
        inserted++;
        if ((inserted + failed) % 100 === 0) {
          console.log('[PROGRESS] ok=%d fail=%d skipExist=%d skipPdf=%d skipNonMevzuat=%d total=%d', inserted, failed, skippedExisting, skippedPdf, skippedNotMevzuatPath, sourceDocs.length);
        }
        if (DELAY_MS > 0) await sleep(DELAY_MS);
      } catch (err) {
        failed++;
        await appendFailed(failedList, {
          reason: 'fetch_detay_failed',
          message: String(err?.message || 'unknown error'),
          at: new Date().toISOString(),
          context: { mevzuatListeId: String(mevzuatListeId), url: rawUrl, urlAbsolute },
        });
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, sourceDocs.length || 1) }, () => worker()));

  console.log('--- Ozet ---');
  console.log('Taranan:', sourceDocs.length);
  console.log('Eklenen/Guncellenen:', inserted);
  console.log('Skip (mevcut):', skippedExisting);
  console.log('Skip (pdf):', skippedPdf);
  console.log('Skip (url mevzuat? degil):', skippedNotMevzuatPath);
  console.log('Hata:', failed);

  await client.close();
}

run().catch((err) => {
  console.error('[FATAL]', String(err?.message || err));
  process.exit(1);
});
