import 'dotenv/config';
import { MongoClient } from 'mongodb';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collName = process.env.ISTINAF_HUKUK_DETAY_COLLECTION || 'istinaf_hukuk_karar_detay';

const BATCH_SIZE = Math.max(50, Number(process.env.KANUN_REF_BATCH_SIZE || 500) || 500);
const FORCE = String(process.env.KANUN_REF_FORCE || 'false') === 'true';
const LIMIT = Math.max(0, Number(process.env.KANUN_REF_LIMIT || 0) || 0);

const refRegex = /(\d{3,5})\s+say[ıi]l[ıi]\s+([^.\n;:]{0,180}?Kanun[^\s,.;:\)\]]*)/giu;

function stripHtml(html) {
  return String(html || '')
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;/gi, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function extractArticleNo(snippet) {
  const m1 = snippet.match(/(\d+)\.\s*madd(?:e|es(?:i|inin|ine|inden))/i);
  if (m1?.[1]) return Number(m1[1]);
  const m2 = snippet.match(/(\d+)\s*(?:inci|nci|ncı|ncu|uncu)\b/i);
  if (m2?.[1]) return Number(m2[1]);
  return null;
}

function canonicalizeName(name) {
  return String(name || '')
    .replace(/\s+/g, ' ')
    .trim();
}

function extractKanunReferences(contentHtml) {
  const text = stripHtml(contentHtml);
  const refs = [];
  const seen = new Set();

  let m;
  while ((m = refRegex.exec(text)) !== null) {
    const lawNo = Number(m[1]);
    const lawNameRaw = canonicalizeName(m[2]);
    const matchRaw = canonicalizeName(m[0]);
    const start = Math.max(0, (m.index || 0) - 60);
    const end = Math.min(text.length, (m.index || 0) + matchRaw.length + 80);
    const snippet = text.slice(start, end);
    const articleNo = extractArticleNo(snippet);

    const dedupeKey = `${lawNo}|${lawNameRaw.toLocaleLowerCase('tr-TR')}|${articleNo ?? ''}`;
    if (seen.has(dedupeKey)) continue;
    seen.add(dedupeKey);

    refs.push({
      lawNo,
      lawName: lawNameRaw,
      matchedText: matchRaw,
      articleNo,
    });
  }

  return refs;
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();
  const coll = client.db(dbName).collection(collName);

  const query = FORCE
    ? { contentHtml: { $exists: true, $type: 'string', $ne: '' } }
    : { contentHtml: { $exists: true, $type: 'string', $ne: '' }, kanunReferencesExtracted: { $ne: true } };

  const cursor = coll.find(query, { projection: { _id: 1, contentHtml: 1 } });
  if (LIMIT > 0) cursor.limit(LIMIT);

  let scanned = 0;
  let updated = 0;
  let withRefs = 0;
  let ops = [];

  for await (const doc of cursor) {
    scanned++;
    const refs = extractKanunReferences(doc.contentHtml);
    if (refs.length > 0) withRefs++;

    ops.push({
      updateOne: {
        filter: { _id: doc._id },
        update: {
          $set: {
            kanunReferences: refs,
            kanunReferencesCount: refs.length,
            kanunReferencesExtracted: true,
            kanunReferencesExtractedAt: new Date(),
          },
        },
      },
    });

    if (ops.length >= BATCH_SIZE) {
      const r = await coll.bulkWrite(ops, { ordered: false });
      updated += r.modifiedCount || 0;
      ops = [];
      console.log('[PROGRESS] scanned=%d updated=%d withRefs=%d', scanned, updated, withRefs);
    }
  }

  if (ops.length > 0) {
    const r = await coll.bulkWrite(ops, { ordered: false });
    updated += r.modifiedCount || 0;
  }

  console.log('--- Ozet ---');
  console.log('Collection: %s', collName);
  console.log('Scanned: %d', scanned);
  console.log('Updated: %d', updated);
  console.log('With refs: %d', withRefs);

  await client.close();
}

run().catch((err) => {
  console.error('[FATAL]', String(err?.message || err));
  process.exit(1);
});
