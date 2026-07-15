import 'dotenv/config';
import { MongoClient } from 'mongodb';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName = process.env.YEREL_HUKUK_COLLECTION || 'yerel_hukuk_karar_liste';
const BATCH_SIZE = Math.max(1, Number(process.env.YEREL_HUKUK_CATEGORIZE_BATCH_SIZE) || 1000);

function hasDigit(s) {
  return /\d/.test(s);
}

const COURT_TYPE_START_RE =
  /^(asliye|sulh|ağır|agir|icra|iş|is|aile|tüketici|tuketici|kadastro|fikri|sınai|sinai|idare|vergi|ceza|hukuk|ticaret)$/i;

/**
 * "İstanbul Anadolu 4. Asliye Ticaret Mahkemesi"
 *  -> city: "İstanbul Anadolu"
 *  -> type: "4. Asliye Ticaret Mahkemesi"
 *
 * "Antalya 3. Asliye Ticaret Mahkemesi"
 *  -> city: "Antalya"
 *  -> type: "3. Asliye Ticaret Mahkemesi"
 */
function parseBirimAdi(birimAdi) {
  const raw = String(birimAdi || '').trim().replace(/\s+/g, ' ');
  if (!raw) return { city: null, type: null };

  const tokens = raw.split(' ');
  const firstDigitIdx = tokens.findIndex((t) => hasDigit(t));

  if (firstDigitIdx !== -1) {
    const city = tokens.slice(0, firstDigitIdx).join(' ').trim() || null;
    const type = tokens.slice(firstDigitIdx).join(' ').trim() || null;
    return { city, type };
  }

  // Sayi yoksa mahkeme tipi kelimesinin basladigi noktadan bol.
  const typeStartIdx = tokens.findIndex((t) => COURT_TYPE_START_RE.test(t));
  if (typeStartIdx > 0) {
    const city = tokens.slice(0, typeStartIdx).join(' ').trim() || null;
    const type = tokens.slice(typeStartIdx).join(' ').trim() || null;
    return { city, type };
  }

  // Son care: "Mahkemesi" geciyorsa onu type kabul et.
  const mahkemesiIdx = tokens.findIndex((t) => /^mahkemesi$/i.test(t));
  if (mahkemesiIdx > 0) {
    const city = tokens.slice(0, mahkemesiIdx).join(' ').trim() || null;
    const type = tokens.slice(mahkemesiIdx).join(' ').trim() || null;
    return { city, type };
  }

  return { city: raw, type: null };
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();

  const coll = client.db(dbName).collection(collectionName);
  const query = {
    $or: [{ categorized: { $ne: true } }, { type: null }, { type: { $exists: false } }],
  };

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
    const { city, type } = parseBirimAdi(doc.birimAdi);
    bulkOps.push({
      updateOne: {
        filter: { _id: doc._id },
        update: {
          $set: {
            city,
            type,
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
