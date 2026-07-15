/**
 * Resmi Gazete – fihrist (tarih bazlı, benzersiz gün)
 * Liste: aynı resmiGazeteTarihi (gün) birden fazla satırda olabilir → tek GET /fihrist?tarih=YYYY-MM-DD
 * Detay: #gunluk-akis HTML + resmiGazeteListeIds. Tarih için detay varsa istek/DB yok.
 *
 * Paralel: RESMIGAZETE_DETAY_CONCURRENCY worker, her biri farklı tarih; 429 → global bekleme.
 */

import 'dotenv/config';
import axios from 'axios';
import * as cheerio from 'cheerio';
import { MongoClient } from 'mongodb';

const BASE = process.env.RESMIGAZETE_BASE_URL || 'https://resmigazete.gov.tr';
const YEAR_RAW = process.env.RESMIGAZETE_YEAR;
const YEAR =
  YEAR_RAW != null && String(YEAR_RAW).trim() !== '' ? Number(YEAR_RAW) : null;

const CONCURRENCY = Math.max(1, Number(process.env.RESMIGAZETE_DETAY_CONCURRENCY) || 8);
const DELAY_MS = Number(process.env.RESMIGAZETE_DETAY_DELAY_MS) || 0;
const REQUEST_TIMEOUT = Number(process.env.RESMIGAZETE_DETAY_TIMEOUT_MS) || 60000;
const MAX_RETRIES = Math.max(1, Number(process.env.RESMIGAZETE_DETAY_MAX_RETRIES) || 3);
const RETRY_DELAY_MS = Number(process.env.RESMIGAZETE_DETAY_RETRY_DELAY_MS) || 5000;
const RETRY_429_DELAY_MS = Number(process.env.RESMIGAZETE_DETAY_429_DELAY_MS) || 20000;

const FORCE_REFRESH =
  String(process.env.RESMIGAZETE_DETAY_FORCE || '').toLowerCase() === 'true' ||
  process.env.RESMIGAZETE_DETAY_FORCE === '1';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const listeCollName = process.env.RESMIGAZETE_COLLECTION || 'resmi_gazete_liste';
const detayCollName = process.env.RESMIGAZETE_DETAY_COLLECTION || 'resmi_gazete_detay';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let globalThrottleUntil = 0;

async function awaitGlobalThrottle() {
  const now = Date.now();
  if (globalThrottleUntil > now) {
    const w = globalThrottleUntil - now;
    console.log('[WAIT] Global throttle %ds', Math.ceil(w / 1000));
    await sleep(w);
  }
}

function toTarihKey(v) {
  if (v == null) return null;
  if (typeof v === 'string') {
    const m = v.match(/^(\d{4}-\d{2}-\d{2})/);
    return m ? m[1] : null;
  }
  if (v instanceof Date) return v.toISOString().slice(0, 10);
  return null;
}

function yearFromTarihKey(tarihKey) {
  if (!tarihKey) return null;
  const y = Number(tarihKey.slice(0, 4));
  return Number.isFinite(y) ? y : null;
}

async function buildTarihToListeIds(listeColl) {
  const query =
    YEAR != null && Number.isFinite(YEAR) ? { year: YEAR } : { resmiGazeteTarihi: { $exists: true, $ne: null } };

  const map = new Map();
  const cursor = listeColl.find(query, { projection: { resmiGazeteTarihi: 1 } });
  for await (const doc of cursor) {
    const k = toTarihKey(doc.resmiGazeteTarihi);
    if (!k) continue;
    if (!map.has(k)) map.set(k, []);
    map.get(k).push(doc._id);
  }
  return map;
}

async function fetchFihristHtml(tarihKey) {
  const url = `${BASE}/fihrist?tarih=${encodeURIComponent(tarihKey)}`;
  let lastErr = null;

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      await awaitGlobalThrottle();
      const { data, status } = await axios.get(url, {
        headers: {
          'User-Agent':
            'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
          Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
          'Accept-Language': 'tr-TR,tr;q=0.9',
          Referer: `${BASE}/`,
        },
        timeout: REQUEST_TIMEOUT,
        responseType: 'text',
        validateStatus: () => true,
      });

      if (status === 429) {
        globalThrottleUntil = Math.max(globalThrottleUntil, Date.now() + RETRY_429_DELAY_MS);
        console.warn(
          '[429] %s — tum workerlar ~%ds bekleyecek (%d/%d)',
          tarihKey,
          Math.ceil(RETRY_429_DELAY_MS / 1000),
          attempt,
          MAX_RETRIES
        );
        await sleep(RETRY_429_DELAY_MS);
        lastErr = new Error('HTTP 429');
        if (attempt >= MAX_RETRIES) break;
        continue;
      }

      if (status !== 200 || typeof data !== 'string') {
        throw new Error(`HTTP ${status} veya metin değil`);
      }
      if (data.length < 500) {
        throw new Error(`Çok kısa yanıt (${data.length} byte)`);
      }
      return { url, htmlFull: data };
    } catch (e) {
      lastErr = e;
      if (String(e?.message || '').includes('429')) {
        globalThrottleUntil = Math.max(globalThrottleUntil, Date.now() + RETRY_429_DELAY_MS);
      }
      const last = attempt === MAX_RETRIES;
      console.warn('  [%s] deneme %d/%d: %s', tarihKey, attempt, MAX_RETRIES, e.message);
      if (last) break;
      await sleep(RETRY_DELAY_MS);
    }
  }
  throw lastErr;
}

function extractGunlukAkis(htmlFull) {
  const $ = cheerio.load(htmlFull);
  const el = $('#gunluk-akis');
  if (!el.length) {
    throw new Error('#gunluk-akis bulunamadı (sayfa yapısı değişmiş olabilir)');
  }
  return el.html() ?? '';
}

async function run() {
  console.log(
    'Resmi Gazete fihrist: liste=%s → detay=%s | yil=%s | paralellik=%d | delayMs=%d | 429=%dms',
    listeCollName,
    detayCollName,
    YEAR != null ? String(YEAR) : '(tum liste)',
    CONCURRENCY,
    DELAY_MS,
    RETRY_429_DELAY_MS
  );
  console.log('');

  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(dbName);
  const listeColl = db.collection(listeCollName);
  const detayColl = db.collection(detayCollName);

  await detayColl.createIndex({ tarih: 1 }, { unique: true });

  const tarihToIds = await buildTarihToListeIds(listeColl);
  const tarihler = [...tarihToIds.keys()].sort();
  const total = tarihler.length;
  console.log('Benzersiz tarih sayisi: %d\n', total);

  let skipped = 0;
  let saved = 0;
  let failed = 0;
  let nextI = 0;

  async function worker() {
    while (true) {
      const i = nextI++;
      if (i >= total) return;

      const tarih = tarihler[i];
      const listeIds = tarihToIds.get(tarih) || [];
      const y = yearFromTarihKey(tarih);

      if (!FORCE_REFRESH) {
        const exists = await detayColl.findOne({ tarih }, { projection: { _id: 1 } });
        if (exists) {
          skipped++;
          if (skipped <= 3 || skipped % 200 === 0) {
            console.log('[%d/%d] %s — detay var, atlandi', i + 1, total, tarih);
          }
          if (DELAY_MS > 0) await sleep(DELAY_MS);
          continue;
        }
      }

      try {
        const { url, htmlFull } = await fetchFihristHtml(tarih);
        const html = extractGunlukAkis(htmlFull);
        const doc = {
          tarih,
          year: y,
          url,
          html,
          htmlLength: html.length,
          fragmentSelector: '#gunluk-akis',
          resmiGazeteListeIds: listeIds,
          resmiGazeteListeCount: listeIds.length,
          _fetchedAt: new Date(),
        };
        await detayColl.updateOne({ tarih }, { $set: doc }, { upsert: true });
        saved++;
        if (saved <= 5 || saved % 25 === 0) {
          console.log(
            '[%d/%d] %s — kaydedildi, %d liste id, html %d byte',
            i + 1,
            total,
            tarih,
            listeIds.length,
            html.length
          );
        }
      } catch (e) {
        failed++;
        console.error('[%d/%d] %s — HATA: %s', i + 1, total, tarih, e.message);
      }

      if (DELAY_MS > 0) await sleep(DELAY_MS);
    }
  }

  const workers = Array.from({ length: Math.min(CONCURRENCY, total || 1) }, () => worker());
  await Promise.all(workers);

  console.log('\n--- Ozet ---');
  console.log('Benzersiz tarih: %d', total);
  console.log('Yeni/guncellenen (HTML): %d', saved);
  console.log('Atlandi (detay vardi): %d', skipped);
  console.log('Hata: %d', failed);

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
