/**
 * Bedesten mevzuat liste çekimi
 * POST https://bedesten.adalet.gov.tr/mevzuat/searchDocuments
 *
 * Yanıt paginate olduğu için pageNumber artarak tüm kayıtlar çekilir ve
 * `mevzuat_liste` koleksiyonuna upsert edilir.
 */

import 'dotenv/config';
import crypto from 'crypto';
import axios from 'axios';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { MongoClient } from 'mongodb';

const SEARCH_URL = 'https://bedesten.adalet.gov.tr/mevzuat/searchDocuments';
const APPLICATION_NAME = 'UyapMevzuat';
const MAX_ALLOWED_PAGE_SIZE = 20;
const PAGE_SIZE = Math.min(
  MAX_ALLOWED_PAGE_SIZE,
  Math.max(1, Number(process.env.MEVZUAT_PAGE_SIZE || 10) || 10)
);
const REQUEST_TIMEOUT = 60000;
const MAX_RETRIES = 12;
const RETRY_DELAY_MS = 3000;
const RATE_LIMIT_DELAY_MS = 30000;
const BASE_URL = 'https://www.mevzuat.gov.tr';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const GENERAL_FAILED_JSON = path.join(__dirname, 'general_failed.json');

const TYPE_PROFILES = [
  {
    typeLabel: 'Kanunlar',
    mevzuatTurList: ['KANUN'],
  },
  {
    typeLabel: 'Cumhurbaşkanı Kararnameleri',
    mevzuatTurList: ['CB_KARARNAME'],
  },
  {
    typeLabel: 'Bakanlar Kurulu Yönetmelikleri',
    mevzuatTurList: ['YONETMELIK'],
  },
  {
    typeLabel: 'Cumhurbaşkanı Yönetmelikleri',
    mevzuatTurList: ['CB_YONETMELIK'],
  },
  {
    typeLabel: 'Cumhurbaşkanı Kararları',
    mevzuatTurList: ['CB_KARAR'],
  },
  {
    typeLabel: 'Cumhurbaşkanlığı Genelgeleri',
    mevzuatTurList: ['CB_GENELGE'],
  },
  {
    typeLabel: 'Kanun Hükmünde Kararnameler',
    mevzuatTurList: ['KHK'],
  },
  {
    typeLabel: 'Tüzükler',
    mevzuatTurList: ['TUZUK'],
  },
  {
    typeLabel: 'Kurum ve Kuruluş Yönetmelikleri',
    mevzuatTurList: ['KKY'],
  },
  {
    typeLabel: 'Üniversite Yönetmelikleri',
    mevzuatTurList: ['UY'],
  },
  {
    typeLabel: 'Tebliğler',
    mevzuatTurList: ['TEBLIGLER'],
  },
  {
    typeLabel: 'Mülga Mevzuat',
    mevzuatTurList: ['MULGA'],
  },
];

const onlyTypesRaw = (process.env.MEVZUAT_ONLY_TYPES || '').trim();
const ONLY_TYPES = onlyTypesRaw
  ? new Set(onlyTypesRaw.split(',').map((s) => s.trim()).filter(Boolean))
  : null;

const mongoUri = 'mongodb://localhost:27017';
const dbName = 'uyap';
const collectionName = 'mevzuat_liste';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function loadGeneralFailed() {
  try {
    const raw = await fs.readFile(GENERAL_FAILED_JSON, 'utf8');
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

async function appendGeneralFailed(entry) {
  const list = await loadGeneralFailed();
  list.push(entry);
  await fs.writeFile(GENERAL_FAILED_JSON, JSON.stringify(list, null, 2), 'utf8');
}

const http = axios.create({
  timeout: REQUEST_TIMEOUT,
  validateStatus: () => true,
  headers: {
    'Content-Type': 'application/json',
    Accept: 'application/json, text/plain, */*',
    Origin: 'https://bedesten.adalet.gov.tr',
    Referer: 'https://bedesten.adalet.gov.tr/',
    'User-Agent':
      'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
  },
});

function stableId(row, profile) {
  const key = {
    typeLabel: profile.typeLabel,
    mevzuatTurList: profile.mevzuatTurList,
    mevzuatId: String(row.mevzuatId ?? ''),
    mevzuatNo: String(row.mevzuatNo ?? ''),
    mevzuatTertip: String(row.mevzuatTertip ?? ''),
  };
  return crypto.createHash('sha256').update(JSON.stringify(key)).digest('hex');
}

function buildPayload(profile, pageNumber) {
  return {
    data: {
      pageSize: PAGE_SIZE,
      pageNumber,
      mevzuatTurList: profile.mevzuatTurList,
      sortFields: ['RESMI_GAZETE_TARIHI'],
      sortDirection: 'desc',
    },
    applicationName: APPLICATION_NAME,
    paging: true,
  };
}

async function fetchPage(profile, pageNumber) {
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const payload = buildPayload(profile, pageNumber);
      const r = await http.post(SEARCH_URL, payload);

      if (r.status === 429) {
        throw new Error('HTTP 429');
      }

      if (r.status !== 200 || !r.data || typeof r.data !== 'object') {
        throw new Error(`HTTP ${r.status} veya gecersiz JSON`);
      }
      if (r.data?.metadata?.FMTY === 'ERROR') {
        throw new Error(r.data?.metadata?.FMTE || r.data?.metadata?.FMC || 'API ERROR');
      }
      return r.data;
    } catch (e) {
      const last = attempt === MAX_RETRIES;
      const isRate = String(e.message || '').includes('429');
      console.warn('[WARN] sayfa=%d deneme=%d/%d -> %s', pageNumber, attempt, MAX_RETRIES, e.message);
      if (last) throw e;
      await sleep(isRate ? RATE_LIMIT_DELAY_MS : RETRY_DELAY_MS);
    }
  }
}

function rowToDoc(row, profile) {
  const mvUid = stableId(row, profile);
  const mevzuatTurObj = row.mevzuatTur || {};
  const rel = row.url || '';
  const absolute = rel ? new URL(rel, `${BASE_URL}/`).href : null;
  const rgDate = row.resmiGazeteTarihi
    ? new Date(row.resmiGazeteTarihi).toISOString().slice(0, 10).split('-').reverse().join('.')
    : null;

  return {
    mvUid,
    listType: profile.typeLabel,
    requestTypeLabel: profile.typeLabel,
    requestMevzuatTur: profile.mevzuatTurList.join(','),
    requestAranacakYer: '1',
    mevzuatId: row.mevzuatId ?? null,
    mevzuatNo: row.mevzuatNo ?? null,
    mevAdi: row.mevzuatAdi ?? null,
    kabulTarih: null,
    kabulTarihDosyaPath: null,
    resmiGazeteTarihi: rgDate,
    resmiGazeteSayisi: row.resmiGazeteSayisi ?? null,
    mevzuatTertip: row.mevzuatTertip ?? null,
    nitelik: null,
    mukerrer: row.mukerrer ?? null,
    mevzuatTur: mevzuatTurObj.id ?? null,
    tuzukMevzuatTur: 0,
    fileType: 1,
    mevzuatTurEnumString: mevzuatTurObj.description ?? mevzuatTurObj.name ?? null,
    url: rel,
    urlAbsolute: absolute,
    docUrl: null,
    pdfUrl: null,
    tur: 1,
    isPlainTextBlank: false,
    resmiGazeteTarihiGun: row.resmiGazeteTarihi
      ? String(new Date(row.resmiGazeteTarihi).getUTCDate())
      : null,
    resmiGazeteTarihiAy: row.resmiGazeteTarihi
      ? String(new Date(row.resmiGazeteTarihi).getUTCMonth() + 1)
      : null,
    resmiGazeteTarihiYil: row.resmiGazeteTarihi
      ? String(new Date(row.resmiGazeteTarihi).getUTCFullYear())
      : null,
    resmiGazeteUrl: null,
    hasDoc: false,
    hasOldLaw: false,
    highlightText: null,
    mevzuatNoCombine: null,
    ekler: row.ekler ?? null,
    gerekceId: row.gerekceId ?? null,
    kayitTarihi: row.kayitTarihi ?? null,
    guncellemeTarihi: row.guncellemeTarihi ?? null,
    _fetchedAt: new Date(),
  };
}

function normalizePayload(res) {
  // API bazen { data: { mevzuatList, total }, metadata } dönüyor,
  // bazen doğrudan { mevzuatList, total } dönebiliyor.
  if (res && typeof res === 'object') {
    const nested = res.data;
    if (
      nested &&
      typeof nested === 'object' &&
      (Array.isArray(nested.mevzuatList) || typeof nested.total !== 'undefined')
    ) {
      return nested;
    }
    if (Array.isArray(res.mevzuatList) || typeof res.total !== 'undefined') {
      return res;
    }
  }
  return {};
}

async function run() {
  let profiles = ONLY_TYPES
    ? TYPE_PROFILES.filter((p) => ONLY_TYPES.has(p.typeLabel))
    : TYPE_PROFILES;

  if (profiles.length === 0) {
    console.warn('MEVZUAT_ONLY_TYPES eslesmedi, tum type profilleri kullanilacak.');
    profiles = TYPE_PROFILES;
  }

  const client = new MongoClient(mongoUri);
  await client.connect();
  const coll = client.db(dbName).collection(collectionName);

  await coll.createIndex({ mvUid: 1 }, { unique: true });
  await coll.createIndex({ listType: 1, mevzuatNo: 1 });

  let allUpserted = 0;
  let allModified = 0;

  for (const profile of profiles) {
    console.log('--- TYPE: %s (%s) ---', profile.typeLabel, profile.mevzuatTurList.join(','));

    let pageNumber = 1;
    let total = null;
    let processed = 0;
    let upserted = 0;
    let modified = 0;

    while (true) {
      let res;
      try {
        res = await fetchPage(profile, pageNumber);
      } catch (err) {
        await appendGeneralFailed({
          reason: 'page_fetch_failed',
          message: String(err?.message || 'unknown error'),
          at: new Date().toISOString(),
          request: {
            url: SEARCH_URL,
            method: 'POST',
            payload: buildPayload(profile, pageNumber),
          },
          context: {
            listType: profile.typeLabel,
            pageNumber,
            pageSize: PAGE_SIZE,
          },
        });
        console.error(
          '[FAILED] TYPE=%s page=%d hata loglandi (%s)',
          profile.typeLabel,
          pageNumber,
          GENERAL_FAILED_JSON
        );
        pageNumber += 1;
        continue;
      }

      const payload = normalizePayload(res);
      const rows = Array.isArray(payload.mevzuatList) ? payload.mevzuatList : [];
      const rowTotal = Number(payload.total) || 0;

      if (total === null) {
        total = rowTotal;
        console.log('Toplam kayit (API): %d', total);
      }

      if (rows.length === 0) break;

      const docs = rows.map((row) => rowToDoc(row, profile));
      const mvUids = docs.map((d) => d.mvUid);
      const existing = await coll
        .find({ mvUid: { $in: mvUids } }, { projection: { mvUid: 1 } })
        .toArray();
      const existingSet = new Set(existing.map((e) => e.mvUid));
      const newDocs = docs.filter((d) => !existingSet.has(d.mvUid));

      let inserted = 0;
      if (newDocs.length > 0) {
        const result = await coll.insertMany(newDocs, { ordered: false });
        inserted = result.insertedCount || 0;
      }
      upserted += inserted;
      processed += rows.length;

      console.log(
        'page=%d ... %d kayit (yeni %d, atlanan %d) — %d / %d',
        pageNumber,
        rows.length,
        inserted,
        rows.length - inserted,
        Math.min(processed, total),
        total
      );

      if (processed >= total || rows.length < PAGE_SIZE) break;
      pageNumber += 1;
      await sleep(250);
    }

    const typeCount = await coll.countDocuments({ listType: profile.typeLabel });
    console.log(
      'TYPE ozet: %s -> koleksiyonda %d kayit, bu calismada yeni %d / guncellenen %d\n',
      profile.typeLabel,
      typeCount,
      upserted,
      modified
    );
    allUpserted += upserted;
    allModified += modified;
  }

  const totalCount = await coll.countDocuments({});
  console.log('--- Ozet ---');
  console.log('Toplam koleksiyon kayit sayisi: %d', totalCount);
  console.log('Bu calisma: yeni %d, guncellenen %d', allUpserted, allModified);

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
