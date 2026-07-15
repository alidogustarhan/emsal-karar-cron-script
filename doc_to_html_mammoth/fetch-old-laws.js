import 'dotenv/config';
import fs from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import axios from 'axios';
import * as cheerio from 'cheerio';
import mammoth from 'mammoth';
import { MongoClient } from 'mongodb';

const execFileAsync = promisify(execFile);

const BASE_URL = 'https://www.mevzuat.gov.tr';
const REQUEST_TIMEOUT_MS = Math.max(5000, Number(process.env.OLD_LAW_TIMEOUT_MS || 120000) || 120000);
const CONCURRENCY = Math.max(1, Number(process.env.OLD_LAW_CONCURRENCY || 4) || 4);
const DELAY_MS = Math.max(0, Number(process.env.OLD_LAW_DELAY_MS || 250) || 250);
const MAX_RETRIES = Math.max(1, Number(process.env.OLD_LAW_MAX_RETRIES || 5) || 5);
const RETRY_DELAY_MS = Math.max(500, Number(process.env.OLD_LAW_RETRY_DELAY_MS || 3000) || 3000);
const FORCE = String(process.env.OLD_LAW_FORCE || 'false') === 'true';
const REPROCESS_EMPTY = String(process.env.OLD_LAW_REPROCESS_EMPTY || 'true') !== 'false';
const LIMIT = Math.max(0, Number(process.env.OLD_LAW_LIMIT || 0) || 0);

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collName = process.env.MEVZUAT_ANA_COLLECTION || 'mevzuat_liste_2';
const docsDir = process.env.OLD_LAW_DOCS_DIR || path.resolve(process.cwd(), 'doc_to_html_mammoth/docs');
const failedJsonPath =
  process.env.OLD_LAW_FAILED_JSON || path.resolve(process.cwd(), 'doc_to_html_mammoth/failed-old-laws.json');

const http = axios.create({
  timeout: REQUEST_TIMEOUT_MS,
  validateStatus: () => true,
  headers: {
    Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'User-Agent':
      'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
  },
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let sessionCookieHeader = '';

function sanitizePart(v) {
  return String(v || '')
    .replace(/[^A-Za-z0-9._-]+/g, '_')
    .replace(/^_+|_+$/g, '');
}

function buildOldLawPageUrl(kanunSayisi, mevzuatTertip) {
  const q = new URLSearchParams({
    kanunSayisi: String(kanunSayisi),
    mevzuatTertip: String(mevzuatTertip),
  });
  return `${BASE_URL}/EskiKanunlar?${q.toString()}`;
}

async function fetchWithRetry(url, responseType = 'text') {
  let lastErr = null;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const headers = {
        Referer: `${BASE_URL}/Anasayfa`,
        Origin: BASE_URL,
        'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
        ...(sessionCookieHeader ? { Cookie: sessionCookieHeader } : {}),
      };
      const res = await http.get(url, { responseType, headers });
      if (res.status >= 200 && res.status < 300) return res;
      if (res.status === 403) {
        await refreshSessionCookies();
      }
      throw new Error(`HTTP ${res.status}`);
    } catch (err) {
      lastErr = err;
      if (attempt >= MAX_RETRIES) break;
      await sleep(RETRY_DELAY_MS);
    }
  }
  throw lastErr;
}

function extractCookieHeader(setCookieArr) {
  if (!Array.isArray(setCookieArr)) return '';
  const pairs = [];
  for (const row of setCookieArr) {
    const first = String(row || '').split(';')[0]?.trim();
    if (first) pairs.push(first);
  }
  return pairs.join('; ');
}

async function refreshSessionCookies() {
  try {
    const res = await http.get(`${BASE_URL}/Anasayfa`, {
      responseType: 'text',
      headers: {
        Referer: `${BASE_URL}/`,
        Origin: BASE_URL,
        'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
      },
    });
    const cookieHeader = extractCookieHeader(res.headers?.['set-cookie']);
    if (cookieHeader) sessionCookieHeader = cookieHeader;
  } catch {
    // session cookie yenilenemezse mevcut haliyle devam edilir
  }
}

function extractDocLinks(pageHtml) {
  const $ = cheerio.load(String(pageHtml || ''));
  const links = new Map();
  $('a[href]').each((_, el) => {
    const href = $(el).attr('href');
    if (!href) return;
    const abs = new URL(href, BASE_URL).href;
    const lower = abs.toLowerCase();
    if (lower.endsWith('.doc') || lower.endsWith('.docx')) {
      links.set(abs, true);
    }
  });
  return [...links.keys()];
}

async function fetchDocLinksFromListApi(kanunSayisi, mevzuatTertip, refererUrl) {
  const apiUrl = `${BASE_URL}/EskiKanunlar/EskiKanunlarList?kanunSayisi=${encodeURIComponent(
    kanunSayisi
  )}&mevzuatTertip=${encodeURIComponent(mevzuatTertip)}`;
  const headers = {
    Accept: 'application/json, text/plain, */*',
    Referer: refererUrl,
    Origin: BASE_URL,
    'X-Requested-With': 'XMLHttpRequest',
    'Accept-Language': 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
    ...(sessionCookieHeader ? { Cookie: sessionCookieHeader } : {}),
  };
  const res = await http.get(apiUrl, { responseType: 'json', headers });
  if (res.status !== 200) throw new Error(`HTTP ${res.status}`);
  const arr = Array.isArray(res.data) ? res.data : [];
  const links = new Map();
  for (const item of arr) {
    const docUrl = item?.docUrl;
    if (!docUrl) continue;
    const abs = new URL(String(docUrl), BASE_URL).href;
    const lower = abs.toLowerCase();
    if (lower.endsWith('.doc') || lower.endsWith('.docx')) links.set(abs, true);
  }
  return [...links.keys()];
}

async function convertWordToHtml(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  let docxPath = filePath;
  let tmpDocxPath = null;

  if (ext === '.doc') {
    tmpDocxPath = path.join(
      os.tmpdir(),
      `${path.basename(filePath, ext)}.${Date.now()}.converted.docx`
    );
    await execFileAsync('textutil', ['-convert', 'docx', filePath, '-output', tmpDocxPath]);
    docxPath = tmpDocxPath;
  }

  try {
    const { value: html } = await mammoth.convertToHtml({ path: docxPath });
    return String(html || '');
  } finally {
    if (tmpDocxPath) {
      await fs.rm(tmpDocxPath, { force: true });
    }
  }
}

async function ensureDir() {
  await fs.mkdir(docsDir, { recursive: true });
}

async function loadFailedArray() {
  try {
    const raw = await fs.readFile(failedJsonPath, 'utf8');
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr : [];
  } catch (e) {
    if (e && e.code !== 'ENOENT') {
      console.warn('[WARN] failed-old-laws.json okunamadi: %s', e.message);
    }
    return [];
  }
}

async function flushFailedMap(failedMap) {
  const out = [...failedMap.values()].sort((a, b) => String(a._id).localeCompare(String(b._id)));
  const tmpPath = `${failedJsonPath}.tmp.${Date.now()}.${Math.random().toString(36).slice(2, 8)}`;
  await fs.writeFile(tmpPath, JSON.stringify(out, null, 2), 'utf8');
  await fs.rename(tmpPath, failedJsonPath);
}

async function run() {
  await ensureDir();
  await refreshSessionCookies();
  const failedFromDisk = await loadFailedArray();
  const failedMap = new Map();
  for (const item of failedFromDisk) {
    if (!item || item._id == null) continue;
    failedMap.set(String(item._id), item);
  }
  const client = new MongoClient(mongoUri);
  await client.connect();
  const coll = client.db(dbName).collection(collName);

  const baseQuery = {
    hasOldLaw: true,
    mevzuatNo: { $exists: true, $ne: null },
    mevzuatTertip: { $exists: true, $ne: null },
  };

  const query = FORCE
    ? baseQuery
    : {
        ...baseQuery,
        $or: REPROCESS_EMPTY
          ? [
              { oldLawProcessed: { $ne: true } },
              { oldLawHtml: { $exists: false } },
              { oldLawHtml: null },
              { oldLawHtml: [] },
              { oldLawDocs: { $exists: false } },
              { oldLawDocs: null },
              { oldLawDocs: [] },
            ]
          : [{ oldLawProcessed: { $ne: true } }],
      };

  const cursor = coll.find(query, {
    projection: { _id: 1, mevzuatNo: 1, mevzuatTertip: 1, mevAdi: 1, oldLawHtml: 1 },
  });
  if (LIMIT > 0) cursor.limit(LIMIT);
  const docs = await cursor.toArray();

  let idx = 0;
  let ok = 0;
  let skipped = 0;
  let failed = 0;

  async function worker() {
    while (true) {
      const i = idx++;
      if (i >= docs.length) return;
      const doc = docs[i];
      const kanunSayisi = String(doc.mevzuatNo || '').trim();
      const mevzuatTertip = String(doc.mevzuatTertip || '').trim();
      if (!kanunSayisi || !mevzuatTertip) {
        skipped++;
        continue;
      }

      try {
        const pageUrl = buildOldLawPageUrl(kanunSayisi, mevzuatTertip);
        const pageRes = await fetchWithRetry(pageUrl, 'text');
        let docLinks = [];
        try {
          docLinks = await fetchDocLinksFromListApi(kanunSayisi, mevzuatTertip, pageUrl);
        } catch {
          docLinks = extractDocLinks(pageRes.data);
        }
        if (docLinks.length === 0) {
          await coll.updateOne(
            { _id: doc._id },
            {
              $set: {
                oldLawProcessed: true,
                oldLawProcessedAt: new Date(),
                oldLawHtml: [],
                oldLawDocs: [],
                oldLawPageUrl: pageUrl,
              },
            }
          );
          failedMap.delete(String(doc._id));
          ok++;
          continue;
        }

        const htmlList = [];
        const metaList = [];

        for (let l = 0; l < docLinks.length; l++) {
          const fileUrl = docLinks[l];
          const ext = path.extname(new URL(fileUrl).pathname) || '.doc';
          const fileName = [
            sanitizePart(String(doc._id)),
            sanitizePart(kanunSayisi),
            sanitizePart(mevzuatTertip),
            `${l + 1}${ext}`,
          ].join('__');
          const filePath = path.join(docsDir, fileName);

          const binRes = await fetchWithRetry(fileUrl, 'arraybuffer');
          await fs.writeFile(filePath, Buffer.from(binRes.data));
          const html = await convertWordToHtml(filePath);

          htmlList.push(html);
          metaList.push({
            fileUrl,
            fileName,
            filePath,
            contentType: binRes.headers?.['content-type'] || null,
          });
        }

        await coll.updateOne(
          { _id: doc._id },
          {
            $set: {
              oldLawHtml: htmlList, // array[string]
              oldLawDocs: metaList, // hangi DB kaydı için hangi doc geldi bilgisi
              oldLawPageUrl: pageUrl,
              oldLawProcessed: true,
              oldLawProcessedAt: new Date(),
            },
          }
        );
        failedMap.delete(String(doc._id));

        ok++;
        if ((ok + failed) % 25 === 0) {
          console.log('[PROGRESS] ok=%d fail=%d skip=%d total=%d', ok, failed, skipped, docs.length);
        }
        if (DELAY_MS > 0) await sleep(DELAY_MS);
      } catch (err) {
        failed++;
        failedMap.set(String(doc._id), {
          _id: String(doc._id),
          mevzuatNo: kanunSayisi,
          mevzuatTertip,
          oldLawPageUrl: buildOldLawPageUrl(kanunSayisi, mevzuatTertip),
          error: String(err?.message || 'unknown error'),
          failedAt: new Date().toISOString(),
        });
        await flushFailedMap(failedMap);
        await coll.updateOne(
          { _id: doc._id },
          {
            $set: {
              oldLawError: String(err?.message || 'unknown error'),
              oldLawErrorAt: new Date(),
              oldLawProcessed: false,
            },
          }
        );
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, docs.length || 1) }, () => worker()));
  console.log('--- Ozet ---');
  console.log('Toplam:', docs.length);
  console.log('Basarili:', ok);
  console.log('Atlanan:', skipped);
  console.log('Hatali:', failed);
  await flushFailedMap(failedMap);

  await client.close();
}

run().catch((err) => {
  console.error('[FATAL]', String(err?.message || err));
  process.exit(1);
});
