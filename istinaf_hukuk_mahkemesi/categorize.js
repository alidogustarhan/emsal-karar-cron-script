import 'dotenv/config';
import { MongoClient } from 'mongodb';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName = process.env.ISTINAF_HUKUK_COLLECTION || 'istinaf_hukuk_karar_liste';
const BATCH_SIZE = Math.max(1, Number(process.env.ISTINAF_HUKUK_CATEGORIZE_BATCH_SIZE) || 1000);

function hasDigit(s) {
  return /\d/.test(s);
}

function parseBirimAdi(birimAdi) {
  const raw = String(birimAdi || '').trim().replace(/\s+/g, ' ');
  if (!raw) {
    return { city: null, type: null, typeDetail: null };
  }

  const tokens = raw.split(' ');
  const city = tokens.length ? tokens[0] : null;
  const restTokens = tokens.slice(1);

  if (!restTokens.length) {
    return { city, type: null, typeDetail: null };
  }

  const firstDigitIdx = restTokens.findIndex((t) => hasDigit(t));
  if (firstDigitIdx === -1) {
    return {
      city,
      type: restTokens.join(' ').trim() || null,
      typeDetail: null,
    };
  }

  const type = restTokens.slice(0, firstDigitIdx).join(' ').trim() || null;
  const typeDetail = restTokens.slice(firstDigitIdx).join(' ').trim() || null;

  return { city, type, typeDetail };
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();

  const coll = client.db(dbName).collection(collectionName);
  const query = { categorized: { $ne: true } };

  const total = await coll.countDocuments(query);
  console.log('Kategorilenecek kayit: %d', total);
  if (!total) {
    await client.close();
    return;
  }

  const cursor = coll.find(query, { projection: { _id: 1, birimAdi: 1 } });
  let processed = 0;
  let bulkOps = [];

  for await (const doc of cursor) {
    const { city, type, typeDetail } = parseBirimAdi(doc.birimAdi);
    bulkOps.push({
      updateOne: {
        filter: { _id: doc._id },
        update: {
          $set: {
            city,
            type,
            typeDetail,
            categorized: true,
            _categorizedAt: new Date(),
          },
        },
      },
    });

    if (bulkOps.length >= BATCH_SIZE) {
      await coll.bulkWrite(bulkOps, { ordered: false });
      processed += bulkOps.length;
      console.log('Islenen: %d / %d', processed, total);
      bulkOps = [];
    }
  }

  if (bulkOps.length) {
    await coll.bulkWrite(bulkOps, { ordered: false });
    processed += bulkOps.length;
  }

  console.log('Tamamlandi. Islenen toplam: %d', processed);
  await client.close();
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
