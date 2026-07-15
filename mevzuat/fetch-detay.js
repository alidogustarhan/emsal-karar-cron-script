import "dotenv/config";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import axios from "axios";
import { MongoClient, ObjectId } from "mongodb";
import { syncGerekceForListeDoc, createEmptyGerekceStats } from "./fetch-gerekce.js";

const API_URL = "https://bedesten.adalet.gov.tr/mevzuat/getDocumentContent";
const APPLICATION_NAME = "UyapMevzuat";
const REQUEST_TIMEOUT = Number(process.env.MEVZUAT_DETAY_TIMEOUT_MS || 60000);
const CONCURRENCY = Math.max(1, Number(process.env.MEVZUAT_DETAY_CONCURRENCY || 5));
const DELAY_MS = Number(process.env.MEVZUAT_DETAY_DELAY_MS || 250);
const MAX_RETRIES = Number(process.env.MEVZUAT_DETAY_MAX_RETRIES || 5);
const RETRY_DELAY_MS = Number(process.env.MEVZUAT_DETAY_RETRY_DELAY_MS || 5000);
const RATE_LIMIT_DELAY_MS = Number(process.env.MEVZUAT_DETAY_429_DELAY_MS || 30000);
const MAX_CONTENT_BYTES = Number(process.env.MEVZUAT_DETAY_MAX_CONTENT_BYTES || 6 * 1024 * 1024);

const mongoUri = process.env.MONGO_URI || "mongodb://localhost:27017";
const dbName = process.env.MONGO_DB || "uyap";
const listeCollName = process.env.MEVZUAT_COLLECTION || "mevzuat_liste";
const detayCollName = process.env.MEVZUAT_DETAY_COLLECTION || "mevzuat_liste_detay";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FAILED_JSON =
  process.env.MEVZUAT_DETAY_FAILED_JSON || path.join(__dirname, "failed-document-content.json");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
/** getDocumentContent + getGerekceContent icin ortak 429 throttle */
const throttleRef = { until: 0 };

const http = axios.create({
  timeout: REQUEST_TIMEOUT,
  validateStatus: () => true,
  headers: {
    "Content-Type": "application/json",
    Accept: "application/json, text/plain, */*",
    Origin: "https://bedesten.adalet.gov.tr",
    Referer: "https://bedesten.adalet.gov.tr/",
    "User-Agent":
      "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
  },
});

function buildPayload(mevzuatId) {
  return {
    data: {
      documentType: "MEVZUAT",
      id: String(mevzuatId),
    },
    applicationName: APPLICATION_NAME,
  };
}

function decodeMaybeBase64(raw) {
  if (!raw || typeof raw !== "string") return null;
  try {
    const buf = Buffer.from(raw, "base64");
    if (!buf.length) return null;
    return buf.toString("utf8");
  } catch {
    return null;
  }
}

function trimToBytes(value, maxBytes) {
  if (value == null) return { value: null, truncated: false, bytes: 0 };
  const str = String(value);
  const bytes = Buffer.byteLength(str, "utf8");
  if (bytes <= maxBytes) return { value: str, truncated: false, bytes };
  let lo = 0;
  let hi = str.length;
  while (lo < hi) {
    const mid = Math.ceil((lo + hi) / 2);
    const part = str.slice(0, mid);
    if (Buffer.byteLength(part, "utf8") <= maxBytes) lo = mid;
    else hi = mid - 1;
  }
  const trimmed = str.slice(0, lo);
  return { value: trimmed, truncated: true, bytes };
}

async function loadFailed() {
  try {
    const raw = await fs.readFile(FAILED_JSON, "utf8");
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

async function appendFailed(list, entry) {
  list.push(entry);
  await fs.writeFile(FAILED_JSON, JSON.stringify(list, null, 2), "utf8");
}

async function fetchDetailWithRetry(mevzuatId) {
  let lastErr = null;
  const payload = buildPayload(mevzuatId);

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const now = Date.now();
      if (throttleRef.until > now) {
        console.log("[WAIT] Global rate limit aktif, %ds bekleniyor", Math.ceil((throttleRef.until - now) / 1000));
        await sleep(throttleRef.until - now);
      }

      const res = await http.post(API_URL, payload);

      if (res.status === 429) {
        throw new Error("HTTP 429");
      }
      if (res.status !== 200 || !res.data || typeof res.data !== "object") {
        throw new Error(`HTTP ${res.status} veya gecersiz JSON`);
      }
      if (res.data?.metadata?.FMTY === "ERROR") {
        throw new Error(res.data?.metadata?.FMTE || res.data?.metadata?.FMC || "API ERROR");
      }
      return res.data;
    } catch (err) {
      lastErr = err;
      if (attempt >= MAX_RETRIES) break;
      const msg = String(err?.message || "");
      if (msg.includes("429")) {
        const until = Date.now() + RATE_LIMIT_DELAY_MS;
        if (until > throttleRef.until) throttleRef.until = until;
        console.log("[429] mevzuatId=%s, tum workerlar %ds bekleyecek", String(mevzuatId), Math.ceil(RATE_LIMIT_DELAY_MS / 1000));
        await sleep(RATE_LIMIT_DELAY_MS);
      } else {
        await sleep(RETRY_DELAY_MS);
      }
    }
  }

  throw lastErr;
}

const gerekceDeps = {
  http,
  throttleRef,
  delayMs: DELAY_MS,
  maxRetries: MAX_RETRIES,
  retryDelayMs: RETRY_DELAY_MS,
  rateLimitDelayMs: RATE_LIMIT_DELAY_MS,
  appendFailed,
};

function listeHasGerekceId(doc) {
  const g = doc?.gerekceId;
  if (g == null) return false;
  return String(g).trim() !== "";
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();

  const db = client.db(dbName);
  const listeColl = db.collection(listeCollName);
  const detayColl = db.collection(detayCollName);

  await detayColl.createIndex({ mevzuatListeId: 1 }, { unique: true });
  const failedList = await loadFailed();

  const sourceDocs = await listeColl
    .find(
      { mevzuatId: { $exists: true, $ne: null } },
      {
        projection: {
          _id: 1,
          mvUid: 1,
          listType: 1,
          mevzuatId: 1,
          mevzuatNo: 1,
          mevzuatTur: 1,
          mevzuatTertip: 1,
          mevAdi: 1,
          urlAbsolute: 1,
          gerekceId: 1,
        },
      }
    )
    .toArray();

  console.log(
    "[START] Detay + gerekce. Kayit=%d, concurrency=%d, timeoutMs=%d",
    sourceDocs.length,
    CONCURRENCY,
    REQUEST_TIMEOUT
  );

  let index = 0;
  let inserted = 0;
  let skipped = 0;
  let failed = 0;
  const gerekceStats = createEmptyGerekceStats();

  async function worker() {
    while (true) {
      const i = index++;
      if (i >= sourceDocs.length) return;
      const doc = sourceDocs[i];
      const mevzuatListeId = doc._id instanceof ObjectId ? doc._id : new ObjectId(String(doc._id));

      const existing = await detayColl.findOne(
        { mevzuatListeId },
        { projection: { _id: 1, content: 1 } }
      );
      if (existing && process.env.MEVZUAT_DETAY_FORCE !== "true") {
        skipped++;
        if (skipped <= 10 || skipped % 250 === 0) {
          console.log("[SKIP] listeId=%s zaten var (skip=%d)", String(mevzuatListeId), skipped);
        }
        if (listeHasGerekceId(doc)) {
          try {
            await syncGerekceForListeDoc(doc, detayColl, failedList, gerekceStats, gerekceDeps);
          } catch (e) {
            console.error("[GEREKCE] listeId=%s beklenmeyen hata: %s", String(mevzuatListeId), e?.message || e);
          }
        }
        continue;
      }

      const mevzuatId = doc.mevzuatId;
      if (!mevzuatId) {
        failed++;
        await appendFailed(failedList, {
          reason: "mevzuat_id_missing",
          at: new Date().toISOString(),
          context: { mevzuatListeId: String(mevzuatListeId), mvUid: doc.mvUid ?? null },
        });
        continue;
      }

      try {
        const response = await fetchDetailWithRetry(mevzuatId);
        const payload = response?.data || {};
        const contentRaw = payload.content || null;
        const mimeType = String(payload?.mimeType || "").toLowerCase();
        const contentDecoded = mimeType === "application/pdf" ? null : decodeMaybeBase64(contentRaw);
        const rawSafe = trimToBytes(contentRaw, MAX_CONTENT_BYTES);
        const decodedSafe = trimToBytes(contentDecoded, MAX_CONTENT_BYTES);

        const insertDoc = {
          mevzuatListeId,
          mevzuatListeIdStr: String(mevzuatListeId),
          mvUid: doc.mvUid ?? null,
          listType: doc.listType ?? null,
          mevzuatId: String(mevzuatId),
          mevzuatNo: doc.mevzuatNo ?? null,
          mevzuatTur: doc.mevzuatTur ?? null,
          mevzuatTertip: doc.mevzuatTertip ?? null,
          mevAdi: doc.mevAdi ?? null,
          urlAbsolute: doc.urlAbsolute ?? null,
          resourceType: payload?.mimeType || null,
          mimeType: payload?.mimeType || null,
          version: payload?.version ?? null,
          content: rawSafe.value,
          contentDecoded: decodedSafe.value,
          contentTruncated: rawSafe.truncated,
          contentDecodedTruncated: decodedSafe.truncated,
          contentRawBytes: rawSafe.bytes,
          contentDecodedBytes: decodedSafe.bytes,
          status: "pending",
          actions: [],
          _fetchedAt: new Date(),
        };
        if (listeHasGerekceId(doc)) {
          insertDoc.gerekceId = String(doc.gerekceId).trim();
        }

        await detayColl.insertOne(insertDoc);

        inserted++;
        console.log("[OK] listeId=%s mevzuatId=%s (eklenen=%d)", String(mevzuatListeId), String(mevzuatId), inserted);
        if ((inserted + failed + skipped) % 100 === 0) {
          console.log("[PROGRESS] ok=%d skip=%d fail=%d / total=%d", inserted, skipped, failed, sourceDocs.length);
        }
        if (DELAY_MS > 0) await sleep(DELAY_MS);
        if (listeHasGerekceId(doc)) {
          try {
            await syncGerekceForListeDoc(doc, detayColl, failedList, gerekceStats, gerekceDeps);
          } catch (e) {
            console.error("[GEREKCE] listeId=%s beklenmeyen hata: %s", String(mevzuatListeId), e?.message || e);
          }
        }
      } catch (err) {
        failed++;
        console.log("[ERR] listeId=%s mevzuatId=%s -> %s", String(mevzuatListeId), String(mevzuatId), String(err?.message || "unknown"));
        await appendFailed(failedList, {
          reason: "get_document_content_failed",
          message: String(err?.message || "unknown error"),
          at: new Date().toISOString(),
          request: {
            url: API_URL,
            method: "POST",
            payload: buildPayload(mevzuatId),
          },
          context: {
            mevzuatListeId: String(mevzuatListeId),
            mvUid: doc.mvUid ?? null,
            mevzuatId: String(mevzuatId),
            listType: doc.listType ?? null,
          },
        });
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, sourceDocs.length || 1) }, () => worker()));

  console.log("--- Ozet ---");
  console.log("Taranan:", sourceDocs.length);
  console.log("Eklenen:", inserted);
  console.log("Atlanan(mevcut):", skipped);
  console.log("Hata:", failed);
  console.log(
    "Gerekce: ok=%d fail=%d skip(detay yok)=%d skip(mvUid yok)=%d skip(zaten context)=%d",
    gerekceStats.gerekceOk,
    gerekceStats.gerekceFail,
    gerekceStats.gerekceSkipNoDetay,
    gerekceStats.gerekceSkipNoMvUid,
    gerekceStats.gerekceSkippedHasContext
  );

  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
