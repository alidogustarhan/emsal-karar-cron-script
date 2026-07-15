# UYAP Emsal Karar – Brute-force + MongoDB

Emsal karar API’sine (`https://emsal.uyap.gov.tr/aramalist`) alfabe brute-force ile istek atar, gelen veriyi MongoDB’ye yazar. **id** zaten varsa kayıt atlanır.

## Kurulum

```bash
npm install
```

## Ayarlar (.env)

`.env.example` dosyasını `.env` olarak kopyalayıp düzenleyin:

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `MONGO_URI` | MongoDB bağlantı adresi | `mongodb://localhost:27017` |
| `MONGO_DB` | Veritabanı adı | `uyap` |
| `MONGO_COLLECTION` | Koleksiyon adı | `emsal_karar` |
| **`REQUESTS_PER_SECOND`** | Saniyedeki istek sayısı | `10` |
| `MIN_WORD_LENGTH` | Min kelime uzunluğu (brute-force) | `3` |
| `MAX_WORD_LENGTH` | Max kelime uzunluğu | `3` |

İstek hızını değiştirmek için `.env` içinde `REQUESTS_PER_SECOND=10` değerini istediğiniz sayıya (örn. 5 veya 20) çevirmeniz yeterli.

## Çalıştırma

MongoDB’nin çalıştığından emin olun, sonra:

```bash
npm start
```

Script:

- Türkçe alfabeyle en az 3 harfli tüm kelime kombinasyonları için istek atar.
- Her kelime için sayfaları (pageNumber 1, 2, …) dolaşır.
- Gelen her kayıtta **id** MongoDB’de yoksa ekler, varsa eklemez.
- Saniyede `REQUESTS_PER_SECOND` istek kullanır (varsayılan 10).

## Veri yapısı (MongoDB)

Her belge API’deki gibi: `id`, `daire`, `esasNo`, `kararNo`, `kararTarihi`, `arananKelime`, `durum`, `index`. Ek olarak `_fetchedAt` (ilk kayıt tarihi) yazılır.

---

## Detay script'i (karar metni)

Özet kayıtlar toplandıktan sonra karar metinlerini çekmek için:

```bash
npm run detay
```

Detay script'i `emsal.uyap.gov.tr/getDokuman?id=...` adresinden HTML çeker; captcha'da takılmamak için yavaş çalışır ve captcha gelirse bekleyip tekrar dener.

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `DETAIL_DELAY_MS` | İstekler arası bekleme (ms) | `15000` (15 sn) |
| `CAPTCHA_WAIT_MS` | Captcha gelince bekleme (ms) | `90000` (90 sn) |
| `UYAP_COOKIE` | İsteğe bağlı: tarayıcıdan alınan Cookie | - |
| `MONGO_COLLECTION_DETAIL` | Detay koleksiyonu | `emsal_karar_detay` |

---

## Resmi Gazete (liste)

`https://resmigazete.gov.tr/Home/Filter` üzerinden yıllık liste çekilir, MongoDB’ye yazılır.

```bash
npm run resmigazete
```

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `RESMIGAZETE_YEAR` | Başlangıç/bitiş tarihi yılı | `2026` |
| `RESMIGAZETE_PAGE_SIZE` | Sayfa başına kayıt (10–500) | `100` |
| `RESMIGAZETE_DELAY_MS` | Sayfalar arası bekleme | `1500` |
| `RESMIGAZETE_COLLECTION` | Koleksiyon adı | `resmi_gazete_liste` |

### Resmi Gazete fihrist (HTML detay)

Liste koleksiyonundaki **benzersiz** `resmiGazeteTarihi` günleri için `fihrist?tarih=YYYY-MM-DD` sayfası çekilir; sayfadan yalnızca **`#gunluk-akis`** div’inin **iç HTML’i** (`html` alanı) **`resmi_gazete_detay`** koleksiyonuna yazılır.

```bash
npm run resmigazete:detay
```

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `RESMIGAZETE_DETAY_COLLECTION` | Detay koleksiyonu | `resmi_gazete_detay` |
| `RESMIGAZETE_DETAY_DELAY_MS` | İstekler arası bekleme | `2000` |
| `RESMIGAZETE_DETAY_FORCE` | `true` ise mevcut tarihi yeniden çeker | `false` |

---

## Mevzuat.gov.tr (liste)

`Anasayfa/MevzuatDatatable` ile sayfalanmış liste çekilir. Önce `GET /Anasayfa` ile çerez alınır. `npm run mevzuat` tek çalışmada tüm tanımlı type profillerini çeker (Kanunlar, CBK, CB kararları, tüzükler, tebliğler vb.).

```bash
npm run mevzuat
```

Sadece belirli type(lar) için:

```bash
MEVZUAT_ONLY_TYPES="Cumhurbaşkanı Kararnameleri" npm run mevzuat
MEVZUAT_ONLY_TYPES="Kanunlar,Tebliğler" npm run mevzuat
```

**Cumhurbaşkanlığı kararnameleri** kısa yolu:

```bash
npm run mevzuat:cbk
npm run mevzuat:cbk:detay   # mevzuatTurEnumString = "Cumhurbaşkanı Kararnameleri"
```

Detay tablosu yine `mevzuat_liste_detay`; CBK satırları `mevzuatTurEnumString` (ve `listType`) ile ayırt edilir.

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `MEVZUAT_ONLY_TYPES` | Virgüllü type filtresi (opsiyonel) | boş (hepsi) |
| `MEVZUAT_PAGE_SIZE` | Sayfa boyutu | `100` |
| `MEVZUAT_DELAY_MS` | Sayfalar arası bekleme | `1500` |
| `MEVZUAT_COLLECTION` | Koleksiyon | `mevzuat_liste` |
| `MEVZUAT_ARANACAK_IFADE` | Tüm type'larda ortak ifade filtresi | boş |
| `MEVZUAT_BASLANGIC_TARIHI` / `MEVZUAT_BITIS_TARIHI` | İsteğe bağlı filtre | boş |

### Mevzuat detay (HTML)

Liste kayıtları için `mevzuat?MevzuatNo=...&MevzuatTur=...&MevzuatTertip=...` sayfasının **tam HTML**’i çekilir; **`mevzuat_liste_detay`** koleksiyonuna yazılır. Birleştirme alanı: **`mevzuatListeId`** = `mevzuat_liste._id` (ek olarak `mevzuatListeIdStr`, `mvUid`).

```bash
npm run mevzuat:detay
```

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `MEVZUAT_DETAY_COLLECTION` | Detay koleksiyonu | `mevzuat_liste_detay` |
| `MEVZUAT_DETAY_LIST_TYPE` | Tam `listType` eşleşmesi (varsa `ONLY_CUMHUR`’dan öncelikli) | boş |
| `MEVZUAT_DETAY_ONLY_CUMHUR` | `1` / `true`: sadece `mevzuatTurEnumString` = CBK metni (liste tablosundaki alan) | `false` |
| `MEVZUAT_DETAY_CBK_ENUM` | CBK için tam enum metni | `Cumhurbaşkanı Kararnameleri` |
| `MEVZUAT_DETAY_CONCURRENCY` | Paralel worker sayısı | `6` |
| `MEVZUAT_DETAY_DELAY_MS` | Kayıtlar arası bekleme | `2000` |
| `MEVZUAT_DETAY_SAVE_PDF_CONTENT` | `true` ise PDF base64 de kaydedilir (kotayı hızla doldurur) | `false` |
| `MEVZUAT_DETAY_FORCE` | `true` ise mevcut detayı yeniden indirir | `false` |

---

## Danıştay (liste)

`https://bedesten.adalet.gov.tr/emsal-karar/searchDocuments` üzerinden `itemTypeList=["DANISTAYKARAR"]` ile tüm Danıştay kararları sayfalanarak çekilir, MongoDB’ye yazılır.

```bash
npm run danistay
```

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `DANISTAY_COLLECTION` | Koleksiyon | `danistay_karar_liste` |
| `DANISTAY_PAGE_SIZE` | Sayfa boyutu (1–100) | `100` |
| `DANISTAY_DELAY_MS` | Sayfalar arası bekleme | `250` |
| `DANISTAY_START_PAGE` | Baştan kaçıncı sayfa | `1` |
| `DANISTAY_MODE` | `new` (sadece yeni ekle) veya `upsert` | `new` |
| `DANISTAY_RESUME` | `true`: kaldığı sayfadan devam et | `true` |
| `DANISTAY_COOLDOWN_EVERY_N_REQUESTS` | Her N istekte bir cooldown | `10` |
| `DANISTAY_COOLDOWN_MS` | Cooldown süresi (ms) | `20000` |
| `DANISTAY_RETRY_429_DELAY_MS` | 429 alınca bekleme (ms) | `30000` |

### Danıştay detay

`danistay_karar_liste` içindeki `documentId`'lerle `getDocumentContent` çağrılır, sonuçlar `danistay_karar_detay` koleksiyonuna yazılır.

```bash
npm run danistay:detay
```

| Değişken | Açıklama | Varsayılan |
|----------|----------|------------|
| `DANISTAY_DETAY_COLLECTION` | Detay koleksiyonu | `danistay_karar_detay` |
| `DANISTAY_DETAY_RPS` | Saniyedeki istek sayısı | `5` |
| `DANISTAY_DETAY_RESUME` | `true`: kaldığı indeksten devam | `true` |
| `DANISTAY_DETAY_START_INDEX` | Başlangıç indeksi | `0` |
# emsal-karar-cron-script
