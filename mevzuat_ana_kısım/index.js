import 'dotenv/config';
import axios from 'axios';
import crypto from 'crypto';
import { MongoClient } from 'mongodb';

const API_URL = 'https://www.mevzuat.gov.tr/Anasayfa/MevzuatDatatable';
const PAGE_SIZE = Math.max(1, Number(process.env.MEVZUAT_ANA_PAGE_SIZE || 100) || 100);
const START_PAGE = Math.max(1, Number(process.env.MEVZUAT_ANA_START_PAGE || 1) || 1);
const START_OFFSET_RAW = Number(process.env.MEVZUAT_ANA_START_OFFSET);
const START_OFFSET = Number.isFinite(START_OFFSET_RAW)
  ? Math.max(0, Math.floor(START_OFFSET_RAW))
  : (START_PAGE - 1) * PAGE_SIZE;
const START_DRAW = Math.max(1, Math.floor(START_OFFSET / PAGE_SIZE) + 1);
const REQUEST_TIMEOUT_MS = Math.max(5000, Number(process.env.MEVZUAT_ANA_TIMEOUT_MS || 120000) || 120000);
const RETRY_429_DELAY_MS = Math.max(1000, Number(process.env.MEVZUAT_ANA_RETRY_429_MS || 20000) || 20000);
const RETRY_OTHER_DELAY_MS = Math.max(500, Number(process.env.MEVZUAT_ANA_RETRY_MS || 3000) || 3000);
const MAX_RETRIES = Math.max(1, Number(process.env.MEVZUAT_ANA_MAX_RETRIES || 12) || 12);
const USE_PAGE_TOKEN = String(process.env.MEVZUAT_ANA_USE_PAGE_TOKEN || 'false') === 'true';

const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const dbName = process.env.MONGO_DB || 'uyap';
const collectionName = process.env.MEVZUAT_ANA_COLLECTION || 'mevzuat_liste_2';

const PROFILES = [
  {
    id: 'kanunlar',
    type: 'kanun',
    parameters: {
      MevzuatTur: 'Kanun',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
    },
  },
  {
    id: 'cumhurbaskani_kararnameleri',
    type: 'cumhurbaskani_kararnameleri',
    parameters: {
      MevzuatTur: 'CumhurbaskaniKararnameleri',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
      MevzuatNo: '',
    },
    fallbackToken:
      'CfDJ8KrXk3wK5DpCqCVnqgxUapej7X01KfXIla32xURyl7o4Q1ZIUZ2BV4XlrCZTNp0Wr-usYZvx96d-oQo8czk1NorN68EV56eST2JPp09aXI1_jhqF4B_hNTRSY5CVJswaKU7kE-lQVoxOCLy7jDkMej0',
  },
  {
    id: 'cumhurbaskanligi_ve_bakanlar_kurulu_yonetmelikleri',
    type: 'cumhurbaskanligi_ve_bakanlar_kurulu_yonetmelikleri',
    parameters: {
      MevzuatTur: 'CumhurbaskanligiVeBakanlarKuruluYonetmelik',
      YonetmelikMevzuatTur: 'CumhurbaskanligiVeBakanlarKuruluYonetmelik',
      AranacakYer: '2',
    },
  },
  {
    id: 'cumhurbaskani_kararlari',
    type: 'cumhurbaskani_kararlari',
    parameters: {
      MevzuatTur: 'CumhurbaskaniKararlari',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
    },
  },
  {
    id: 'cumhurbaskanligi_genelgeleri',
    type: 'cumhurbaskanligi_genelgeleri',
    parameters: {
      MevzuatTur: 'CumhurbaskanligiGenelgeleri',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: 'Baslik',
      GenelgeSayisi: '',
    },
  },
  {
    id: 'khk',
    type: 'khk',
    parameters: {
      MevzuatTur: 'KHK',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
    },
  },
  {
    id: 'tuzukler',
    type: 'tuzukler',
    parameters: {
      MevzuatTur: 'Tuzuk',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
      TuzukMevzuatTur: '0',
    },
  },
  {
    id: 'kurum_kurulus_universite_yonetmelikleri',
    type: 'kurum_kurulus_universite_yonetmelikleri',
    parameters: {
      MevzuatTur: 'KurumVeKurulusYonetmeligi',
      YonetmelikMevzuatTur: 'KurumKurulusVeUniversiteYonetmelik',
      AranacakYer: '1',
      KurumId: '0',
      UniversiteId: '0',
    },
  },
  {
    id: 'tebligler',
    type: 'tebligler',
    parameters: {
      MevzuatTur: 'Teblig',
      YonetmelikMevzuatTur: 'OsmanliKanunu',
      AranacakYer: '1',
      KurumId: '0',
    },
  },
];

const onlyTypesRaw = (process.env.MEVZUAT_ANA_ONLY_TYPES || '').trim();
const onlyTypes = onlyTypesRaw
  ? new Set(onlyTypesRaw.split(',').map((item) => item.trim()).filter(Boolean))
  : null;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let sessionCookie = '';
let antiforgeryToken = '';
let tokenFromPage = false;

function getTokenForProfile(profile) {
  const envPerProfile = process.env[`MEVZUAT_ANA_ANTIFORGERY_TOKEN_${profile.id.toUpperCase()}`];
  const envGlobal = process.env.MEVZUAT_ANA_ANTIFORGERY_TOKEN;
  return envPerProfile || envGlobal || (USE_PAGE_TOKEN ? antiforgeryToken : '') || profile.fallbackToken || '';
}

function appendFormValue(params, key, value) {
  if (value === null || typeof value === 'undefined') {
    params.append(key, '');
    return;
  }
  if (Array.isArray(value)) {
    value.forEach((item, index) => appendFormValue(params, `${key}[${index}]`, item));
    return;
  }
  if (typeof value === 'object') {
    Object.entries(value).forEach(([childKey, childValue]) => {
      appendFormValue(params, `${key}[${childKey}]`, childValue);
    });
    return;
  }
  params.append(key, String(value));
}

function toFormUrlEncoded(payload) {
  const params = new URLSearchParams();
  Object.entries(payload).forEach(([key, value]) => appendFormValue(params, key, value));
  return params.toString();
}

const http = axios.create({
  timeout: REQUEST_TIMEOUT_MS,
  validateStatus: () => true,
  headers: {
    'Content-Type': 'application/json',
    Accept: 'application/json, text/plain, */*',
    Origin: 'https://www.mevzuat.gov.tr',
    Referer: 'https://www.mevzuat.gov.tr/',
    'User-Agent':
      'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
  },
});

function buildPayload(start, draw, profile) {
  const token = getTokenForProfile(profile);
  const params = {
    MevzuatTur: profile.parameters.MevzuatTur,
    YonetmelikMevzuatTur: profile.parameters.YonetmelikMevzuatTur,
    AranacakIfade: profile.parameters.AranacakIfade ?? '',
    AranacakYer: profile.parameters.AranacakYer,
    BaslangicTarihi: profile.parameters.BaslangicTarihi ?? '',
    BitisTarihi: profile.parameters.BitisTarihi ?? '',
    antiforgerytoken: token,
  };
  if (Object.prototype.hasOwnProperty.call(profile.parameters, 'MevzuatNo')) {
    params.MevzuatNo = profile.parameters.MevzuatNo ?? '';
  }
  if (Object.prototype.hasOwnProperty.call(profile.parameters, 'GenelgeSayisi')) {
    params.GenelgeSayisi = profile.parameters.GenelgeSayisi ?? '';
  }
  if (Object.prototype.hasOwnProperty.call(profile.parameters, 'TuzukMevzuatTur')) {
    params.TuzukMevzuatTur = profile.parameters.TuzukMevzuatTur ?? '';
  }
  if (Object.prototype.hasOwnProperty.call(profile.parameters, 'KurumId')) {
    params.KurumId = profile.parameters.KurumId ?? '';
  }
  if (Object.prototype.hasOwnProperty.call(profile.parameters, 'UniversiteId')) {
    params.UniversiteId = profile.parameters.UniversiteId ?? '';
  }
  return {
    draw,
    columns: [
      { data: null, name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: null, name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
      { data: null, name: '', searchable: true, orderable: false, search: { value: '', regex: false } },
    ],
    order: [],
    start,
    length: PAGE_SIZE,
    search: { value: '', regex: false },
    parameters: params,
  };
}

function buildUniqueKey(row, profile) {
  const key = {
    type: profile.type,
    mevzuatNo: row?.mevzuatNo ?? '',
    mevzuatTur: row?.mevzuatTur ?? '',
    mevzuatTertip: row?.mevzuatTertip ?? '',
    url: row?.url ?? '',
  };
  return crypto.createHash('sha256').update(JSON.stringify(key)).digest('hex');
}

async function fetchPage(start, draw, profile) {
  const payload = buildPayload(start, draw, profile);
  const token = getTokenForProfile(profile);
  if (!token) {
    throw new Error(
      `Token yok: MEVZUAT_ANA_ANTIFORGERY_TOKEN_${profile.id.toUpperCase()} veya MEVZUAT_ANA_ANTIFORGERY_TOKEN ver`
    );
  }
  const shouldSendCookie = tokenFromPage && Boolean(sessionCookie);
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const response = await http.post(API_URL, payload, {
        headers: {
          Cookie: shouldSendCookie ? sessionCookie : undefined,
          Referer: 'https://www.mevzuat.gov.tr/Anasayfa',
          'X-Requested-With': 'XMLHttpRequest',
          'Content-Type': 'application/json',
        },
      });
      if (response.status === 429) {
        throw new Error('HTTP 429');
      }
      if (
        response.status !== 200 ||
        !response.data ||
        typeof response.data !== 'object' ||
        !Object.prototype.hasOwnProperty.call(response.data, 'data')
      ) {
        const preview = String(response?.data ?? '')
          .replace(/\s+/g, ' ')
          .slice(0, 160);
        throw new Error(`HTTP ${response.status} veya gecersiz response (${preview})`);
      }
      return response.data;
    } catch (error) {
      const last = attempt === MAX_RETRIES;
      const is429 = String(error?.message || '').includes('429');
      const is600 = String(error?.message || '').includes('HTTP 600');
      console.warn(
        '[WARN] type=%s start=%d deneme=%d/%d -> %s',
        profile.id,
        start,
        attempt,
        MAX_RETRIES,
        String(error?.message || 'unknown error')
      );
      if (last) throw error;
      if (is600 && !token && USE_PAGE_TOKEN) {
        await refreshSessionCookie();
      }
      await sleep(is429 ? RETRY_429_DELAY_MS : RETRY_OTHER_DELAY_MS);
    }
  }
  throw new Error('fetchPage unexpected exit');
}

async function refreshSessionCookie() {
  const resp = await http.get('https://www.mevzuat.gov.tr/Anasayfa', {
    headers: {
      Referer: 'https://www.mevzuat.gov.tr/',
    },
  });

  const setCookie = resp?.headers?.['set-cookie'];
  if (!Array.isArray(setCookie) || setCookie.length === 0) {
    return;
  }

  sessionCookie = setCookie
    .map((c) => String(c).split(';')[0])
    .filter(Boolean)
    .join('; ');

  const html = typeof resp?.data === 'string' ? resp.data : '';
  const tokenMatch =
    html.match(/name=["']antiforgerytoken["'][^>]*value=["']([^"']+)["']/i) ||
    html.match(/id=["']antiforgerytoken["'][^>]*value=["']([^"']+)["']/i) ||
    html.match(/"antiforgerytoken"\s*:\s*"([^"]+)"/i) ||
    html.match(/antiforgerytoken\s*=\s*["']([^"']+)["']/i);
  if (tokenMatch?.[1]) {
    antiforgeryToken = tokenMatch[1];
    tokenFromPage = true;
  }
}

async function run() {
  const client = new MongoClient(mongoUri);
  await client.connect();
  try {
    if (USE_PAGE_TOKEN) {
      await refreshSessionCookie();
      if (!antiforgeryToken) {
        console.warn('[WARN] Anasayfa icinden antiforgerytoken alinamadi.');
      }
    }
    const coll = client.db(dbName).collection(collectionName);
    await coll.createIndex({ uniqueKey: 1 }, { unique: true });
    const profiles = onlyTypes ? PROFILES.filter((profile) => onlyTypes.has(profile.id)) : PROFILES;

    if (profiles.length === 0) {
      throw new Error('MEVZUAT_ANA_ONLY_TYPES hicbir profile eslesmedi.');
    }

    let insertedGrandTotal = 0;
    for (const profile of profiles) {
      let start = START_OFFSET;
      let draw = START_DRAW;
      let recordsTotal = null;
      let insertedTotal = 0;

      console.log('\n--- TYPE: %s (startPage=%d startOffset=%d draw=%d) ---', profile.id, START_PAGE, START_OFFSET, START_DRAW);

      while (true) {
        const data = await fetchPage(start, draw, profile);
        const rows = Array.isArray(data?.data) ? data.data : [];

        if (recordsTotal == null) {
          recordsTotal = Number(data?.recordsTotal || 0) || 0;
          console.log('Toplam kayit (API): %d', recordsTotal);
        }

        if (rows.length === 0) break;

        const docs = rows.map((row) => {
          const uniqueKey = buildUniqueKey(row, profile);
          return {
            ...row,
            uniqueKey,
            type: profile.type,
            source: 'mevzuat_ana_kısım',
            _pagination: {
              start,
              length: PAGE_SIZE,
              draw,
            },
            _fetchedAt: new Date(),
          };
        });

        const ops = docs.map((doc) => ({
          updateOne: {
            filter: { uniqueKey: doc.uniqueKey },
            update: { $setOnInsert: doc },
            upsert: true,
          },
        }));
        const writeResult = await coll.bulkWrite(ops, { ordered: false });
        const inserted = writeResult?.upsertedCount || 0;
        insertedTotal += inserted;

        console.log(
          'type=%s start=%d length=%d -> pageRows=%d inserted=%d (%d/%d)',
          profile.id,
          start,
          PAGE_SIZE,
          rows.length,
          inserted,
          Math.min(start + rows.length, recordsTotal || start + rows.length),
          recordsTotal || 0
        );

        start += PAGE_SIZE;
        draw += 1;
        if (recordsTotal !== null && start >= recordsTotal) break;
      }

      insertedGrandTotal += insertedTotal;
      console.log('TYPE tamamlandi: %s -> eklenen %d', profile.id, insertedTotal);
    }

    console.log('\nTamamlandi. Toplam eklenen kayit: %d', insertedGrandTotal);
  } finally {
    await client.close();
  }
}

run().catch((error) => {
  console.error('[FATAL]', String(error?.message || error));
  process.exit(1);
});
