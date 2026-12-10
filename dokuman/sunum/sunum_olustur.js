// Sunumu (PPTX) üretir. Kullanım (depo kökünden):
//   cd dokuman/sunum && npm install && cd ../..
//   node dokuman/sunum/sunum_olustur.js            -> dokuman/teslim/BSM461_Proje_1_G221210026_sunum.pptx
// PDF'i python dokuman/pdf_olustur.py üretir (PowerPoint ile dışa aktarır).
// Bütün sayılar raporla aynı kanıt dosyalarından alınmıştır; kaynakları her slaytın altında yazar.

const path = require("path");
const fs = require("fs");
const { execFileSync } = require("child_process");
const JSZip = require("jszip");
const pptxgen = require("pptxgenjs");
const React = require("react");
const { renderToStaticMarkup } = require("react-dom/server");
const sharp = require("sharp");
const fa = require("react-icons/fa6");

const KOK = path.resolve(__dirname, "..", "..");
const GRUP = "G221210026";
const CIKTI = process.env.SUNUM_CIKTI || path.join(KOK, "dokuman", "teslim", `BSM461_Proje_1_${GRUP}_sunum.pptx`);
const UYELER = JSON.parse(fs.readFileSync(path.join(KOK, "dokuman", "uyeler.json"), "utf8"));
const AHMET = UYELER.uyeler[0].ad, MEHMET = UYELER.uyeler[1].ad, SEMIH = UYELER.uyeler[2].ad;

function teslimCommit() {
  try {
    return execFileSync("git", ["rev-parse", "teslim^{commit}"], { cwd: KOK, stdio: ["ignore", "pipe", "ignore"] }).toString().trim();
  } catch (e) {
    return "teslim etiketi yok";
  }
}

// ---------- renkler: panonun yeşili + uyarı turuncusu ----------
const K = {
  koyu: "0F2B27", yesil: "125C4D", yesil2: "1D7A64", nane: "DCEFE6", acik: "F1F6F4",
  vurgu: "C2562F", vurguAcik: "FBEEE8", metin: "122927", gri: "4E6B63", cizgi: "D1E0D9",
  beyaz: "FFFFFF", naneKoyu: "8FD3B8", griCubuk: "9AABA5",
};
const FONT = "Segoe UI";
const KOD = "Consolas";

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE";            // 13,333" x 7,5"
pres.author = UYELER.uyeler.map((u) => u.ad).join(", ");
pres.company = "BSM461";
pres.title = "BSM461 Dönem Projesi · Şablon 2 · " + GRUP;
pres.theme = { headFontFace: FONT, bodyFontFace: FONT };
const S = pres.shapes;
// ---------- düzenler ----------
pres.defineSlideMaster({
  title: "ICERIK",
  background: { color: K.beyaz },
  objects: [
    { placeholder: { options: { name: "ust", type: "body", x: 0.6, y: 0.32, w: 8.6, h: 0.32, fontFace: FONT,
      fontSize: 12, bold: true, color: K.vurgu, margin: 0, valign: "top", charSpacing: 1 }, text: "" } },
    { placeholder: { options: { name: "baslik", type: "title", x: 0.6, y: 0.66, w: 12.1, h: 0.95, fontFace: FONT,
      fontSize: 28, bold: true, color: K.metin, margin: 0, valign: "top", align: "left" }, text: "" } },
    { text: { text: `BSM 461 · Grup ${GRUP} · Şablon 2: Gerçek zamanlı satış ve stok takibi`,
      options: { x: 0.6, y: 7.05, w: 9, h: 0.28, fontFace: FONT, fontSize: 10, color: K.gri, margin: 0 } } },
  ],
  slideNumber: { x: 12.2, y: 7.05, w: 0.53, h: 0.28, fontFace: FONT, fontSize: 10, color: K.gri, align: "right" },
});
pres.defineSlideMaster({
  title: "KOYU",
  background: { color: K.koyu },
  objects: [],
  slideNumber: { x: 12.2, y: 7.05, w: 0.53, h: 0.28, fontFace: FONT, fontSize: 10, color: K.naneKoyu, align: "right" },
});

// ---------- yardımcılar ----------
function yazi(slide, text, o) {
  slide.addText(text, Object.assign({ isTextBox: true, margin: 0, fontFace: FONT, color: K.metin, valign: "top",
    fontSize: 14 }, o));
}
function kutu(slide, o) {
  slide.addShape(S.ROUNDED_RECTANGLE, Object.assign({ rectRadius: 0.08, line: { color: o.fill, width: 0.75 } },
    { x: o.x, y: o.y, w: o.w, h: o.h, fill: { color: o.fill } }, o.cizgi ? { line: { color: o.cizgi, width: 0.75 } } : {},
    { objectName: o.ad || "kutu" }));
}
function anlatan(slide, ad) {
  kutu(slide, { x: 9.65, y: 0.26, w: 3.08, h: 0.38, fill: K.nane, ad: "anlatan" });
  yazi(slide, [{ text: "Anlatan: ", options: { color: K.gri } }, { text: ad, options: { bold: true, color: K.yesil } }],
    { x: 9.65, y: 0.26, w: 3.08, h: 0.38, fontSize: 12, align: "center", valign: "middle" });
}
function kaynak(slide, metin) {
  yazi(slide, metin, { x: 0.6, y: 6.68, w: 12.1, h: 0.28, fontSize: 10, color: K.gri, objectName: "kaynak" });
}
function ok(slide, x, y, w, h, renk, ters) {
  slide.addShape(S.LINE, { x, y, w, h, line: { color: renk, width: 2,
    [ters ? "beginArrowType" : "endArrowType"]: "triangle" } });
}
function basla(bolum, ust, baslik, ad) {
  const slide = pres.addSlide({ masterName: "ICERIK", sectionTitle: bolum });
  slide.addText(ust, { placeholder: "ust" });
  slide.addText(baslik, { placeholder: "baslik" });
  if (ad) anlatan(slide, ad);
  return slide;
}
async function ikon(Ikon, renk) {
  const svg = renderToStaticMarkup(React.createElement(Ikon, { size: 256, color: "#" + renk }));
  const png = await sharp(Buffer.from(svg)).resize(256, 256).png().toBuffer();
  return "image/png;base64," + png.toString("base64");
}
const GRAFIK = {   // bütün grafiklerde aynı etiket görünümü
  catAxisLabelFontFace: FONT, valAxisLabelFontFace: FONT, dataLabelFontFace: FONT, legendFontFace: FONT,
  titleFontFace: FONT, catAxisLabelColor: K.metin, valAxisLabelColor: K.gri, dataLabelColor: K.metin,
  catAxisLabelFontSize: 12, valAxisLabelFontSize: 11, dataLabelFontSize: 12, titleFontSize: 14, titleColor: K.metin,
  legendFontSize: 12, legendColor: K.metin, showTitle: true,
  valGridLine: { color: "E3ECE7", size: 0.75 }, catGridLine: { style: "none" },
  catAxisLineColor: K.cizgi, valAxisLineShow: false,
};
const grafik = (o) => Object.assign({}, GRAFIK, o);

async function main() {
  const commit = teslimCommit();

  // =====================================================================
  // 1. Omurga şeması (yönerge: ilk slayt doldurulmuş omurga şeması)
  // =====================================================================
  pres.addSection({ title: "Giriş" });
  {
    const s = pres.addSlide({ masterName: "KOYU", sectionTitle: "Giriş" });
    yazi(s, "BSM 461 · ŞABLON 2 · GERÇEK ZAMANLI SATIŞ VE STOK TAKİBİ",
      { x: 0.6, y: 0.32, w: 8.4, h: 0.3, fontSize: 12, bold: true, color: K.naneKoyu, charSpacing: 1 });
    yazi(s, "Omurga şeması: her kutuda ne var", { x: 0.6, y: 0.66, w: 8.4, h: 0.7, fontSize: 30, bold: true, color: K.beyaz });
    yazi(s, [{ text: "Grup " + GRUP, options: { bold: true, fontSize: 16, color: K.beyaz, breakLine: true } },
      { text: UYELER.uyeler.map((u) => u.ad).join(" · "), options: { fontSize: 12, color: K.naneKoyu } }],
      { x: 8.2, y: 0.36, w: 4.53, h: 0.8, align: "right" });

    yazi(s, "AKIŞ YOLU · her satış 5 s içinde panoda", { x: 0.6, y: 1.52, w: 6, h: 0.26, fontSize: 11, bold: true,
      color: K.naneKoyu, charSpacing: 1 });
    const ustSira = [
      ["OLAY KAYNAĞI", "Kit üreticisi", ["uretici.py · Python 3.12", "satış · iade · stok girişi", "900 olay/s, tepe 1.800"]],
      ["TOPLAMA", "Kafka üreticisi", ["confluent-kafka 2.6.1", "acks=all · idempotent", "anahtar mağaza:ürün"]],
      ["GÜNLÜK / KUYRUK", "Kafka 4.0", ["KRaft · tek broker", "8 bölüm · RF 1 (kit)", "konu satislar-<deney>"]],
      ["AKIŞ İŞLEME", "Spark 3.5.3", ["stok + ciro, 1 s tetik", "durumlu · tekilleştirme", "1 sa pencere", "watermark 32 dk"]],
      ["SERVİS DEPOSU", "MongoDB 7.0", ["stok · saatlik_ciro", "mutlak değerle upsert", "bileşik indeksler"]],
      ["SUNUM", "Python panosu", [":8050 · 1 s'de bir okur", "kritik stok grafiği", "saatlik ciro grafiği"]],
    ];
    const W = 1.8, ADIM = 2.06, Y = 1.85, H = 1.95;
    ustSira.forEach(([rol, ad, satirlar], i) => {
      const x = 0.6 + i * ADIM;
      kutu(s, { x, y: Y, w: W, h: H, fill: K.beyaz, ad: "omurga-" + rol });
      yazi(s, [
        { text: rol, options: { fontSize: 10, bold: true, color: K.vurgu, breakLine: true, charSpacing: 0.5 } },
        { text: ad, options: { fontSize: 15, bold: true, color: K.metin, breakLine: true, paraSpaceBefore: 2, paraSpaceAfter: 4 } },
        ...satirlar.map((t, j) => ({ text: t, options: { fontSize: 11, color: K.gri, breakLine: j < satirlar.length - 1 } })),
      ], { x: x + 0.12, y: Y + 0.14, w: W - 0.24, h: H - 0.24 });
      if (i < ustSira.length - 1) ok(s, x + W + 0.03, Y + H / 2, ADIM - W - 0.06, 0, K.naneKoyu);
    });

    // alt sıra: ham depolama ve toplu işleme
    const Y2 = 4.72, H2 = 1.72;
    const alt = [
      [0.6, 5.62, "HAM DEPOLAMA · NESNE DEPOSU", "SeaweedFS 4.48 (S3 API)", [
        "ham/satis/tarih=YYYY-MM-DD/*.jsonl · boyut CSV'leri",
        "akış işinden: ham Delta + olay günlüğü Delta (denetim, 10 s)",
        "islenmis/satis (Parquet gzip) · tablolar/satis (Delta)"]],
      [0.6 + 3 * ADIM, W * 3 + (ADIM - W) * 2, "TOPLU İŞLEME", "Spark 3.5.3 + Delta Lake 3.2.1", [
        "temizle → karantina → tekilleştir",
        "Parquet + Delta, tarih bölümlü · stok eşik tablosu",
        "broadcast join → ilk 10 ürün, iade oranı → grafikler"]],
    ];
    alt.forEach(([x, w, rol, ad, satirlar]) => {
      kutu(s, { x, y: Y2, w, h: H2, fill: K.beyaz, ad: "omurga-" + rol });
      yazi(s, [
        { text: rol, options: { fontSize: 10, bold: true, color: K.vurgu, breakLine: true, charSpacing: 0.5 } },
        { text: ad, options: { fontSize: 15, bold: true, color: K.metin, breakLine: true, paraSpaceBefore: 2, paraSpaceAfter: 4 } },
        ...satirlar.map((t, j) => ({ text: t, options: { fontSize: 11, color: K.gri, breakLine: j < satirlar.length - 1 } })),
      ], { x: x + 0.14, y: Y2 + 0.14, w: w - 0.28, h: H2 - 0.24 });
    });
    // oklar: kaynak -> ham (toplu üretim), ham -> toplu, toplu -> akış (eşik tablosu)
    ok(s, 0.6 + W / 2, Y + H + 0.04, 0, Y2 - Y - H - 0.08, K.naneKoyu);
    yazi(s, "--toplu: 14 günlük geçmiş", { x: 0.6 + W / 2 + 0.12, y: Y + H + 0.26, w: 3, h: 0.3, fontSize: 11, color: K.naneKoyu });
    ok(s, 0.6 + 5.62 + 0.03, Y2 + H2 / 2, 0.6 + 3 * ADIM - 0.6 - 5.62 - 0.06, 0, K.naneKoyu);
    const xAkis = 0.6 + 3 * ADIM + W / 2;
    ok(s, xAkis, Y + H + 0.04, 0, Y2 - Y - H - 0.08, K.naneKoyu, true);
    yazi(s, "stok eşik tablosu akış işine döner", { x: xAkis + 0.12, y: Y + H + 0.26, w: 3.6, h: 0.3, fontSize: 11, color: K.naneKoyu });

    yazi(s, "Garanti: Kafka'nın onayladığı her olay ham Delta'ya ve ciroya tam bir kez girer; çökme ve Kafka kesintisi deneyleriyle doğrulandı.",
      { x: 0.6, y: 6.62, w: 11.4, h: 0.35, fontSize: 13, color: K.beyaz });
    s.addNotes(`(${AHMET}) Yönergenin istediği gibi omurga şemasıyla başlıyoruz. Üst sıra akış yolu: kitin üreticisi satış, iade ve stok girişi olayları üretiyor; Kafka üreticisi acks=all ve idempotent yazıyor, anahtar mağaza:ürün. Kafka'da 8 bölüm var. Spark Structured Streaming stok ve saatlik ciroyu 1 saniyelik tetikle durumlu hesaplıyor, sonucu MongoDB'ye mutlak değerle yazıyor; pano MongoDB'yi saniyede bir okuyor. Alt sıra toplu yol: 14 günlük ham JSON S3'te, Spark temizleyip Parquet ve Delta'ya yazıyor, boyut tablolarıyla join edip analiz ediyor. Toplu işin ürettiği stok eşik tablosu akış işine dönüyor. Akış işi ayrıca ham olayları Delta'ya yazıyor; denetim bu kopyadan yapılıyor.`);
  }

  // =====================================================================
  // 2. Senaryo kartı ve ölçek
  // =====================================================================
  {
    const s = basla("Giriş", "SENARYO KARTI VE ÖLÇEK · Z1", "Kartın tepesi 1.800 olay/s: akışı tepeye göre kurduk", AHMET);
    const tiles = [
      ["1.800 olay/s", "tepe yük · ortalama 900"], ["≤ 5 s", "kritik stok uyarısı"],
      ["%1 · ≤ 30 dk", "geç gelen veri"], ["4,36 TB/yıl", "ham JSON · Parquet gzip ile 0,39 TB"],
    ];
    tiles.forEach(([sayi, etiket], i) => {
      const x = 0.6 + (i % 2) * 3.05, y = 1.85 + Math.floor(i / 2) * 1.6;
      kutu(s, { x, y, w: 2.85, h: 1.42, fill: K.acik, ad: "kart-" + i });
      yazi(s, sayi, { x: x + 0.22, y: y + 0.2, w: 2.5, h: 0.6, fontSize: 30, bold: true, color: K.yesil });
      yazi(s, etiket, { x: x + 0.22, y: y + 0.86, w: 2.5, h: 0.45, fontSize: 13, color: K.gri });
    });
    kutu(s, { x: 0.6, y: 5.12, w: 5.9, h: 1.35, fill: K.nane, ad: "karar" });
    yazi(s, [
      { text: "Karar: ", options: { bold: true, color: K.yesil } },
      { text: "bugünkü tepe tek makinede 5 s'ye ancak sığıyor (uçtan uca en çok 4,90 s). İlk tıkanan akışın yığın süresi, sonra tekilleştirme belleği; 10× yükte çok yürütücülü küme şart." },
    ], { x: 0.8, y: 5.24, w: 5.5, h: 1.15, fontSize: 14 });

    yazi(s, "Projenin dört sorusu", { x: 7.0, y: 1.85, w: 5.7, h: 0.4, fontSize: 18, bold: true });
    const sorular = [
      ["AKIŞ 1", "Hangi ürünlerin stoku kritik eşiğin altında?", "durumlu stok sorgusu, 1 s tetik"],
      ["AKIŞ 2", "Mağaza başına saatlik net ciro ne?", "1 saatlik pencere + 32 dk watermark"],
      ["TOPLU 1", "En çok satan 10 ürün hangisi?", "Delta ⋈ ürünler (broadcast join)"],
      ["TOPLU 2", "Mağazaların iade / satış oranı ne?", "Delta ⋈ mağazalar (broadcast join)"],
    ];
    sorular.forEach(([etiket, soru, cevap], i) => {
      const y = 2.42 + i * 1.03;
      kutu(s, { x: 7.0, y, w: 1.05, h: 0.36, fill: etiket.startsWith("AKIŞ") ? K.yesil : K.vurgu, ad: "etiket-" + i });
      yazi(s, etiket, { x: 7.0, y, w: 1.05, h: 0.36, fontSize: 11, bold: true, color: K.beyaz, align: "center", valign: "middle" });
      yazi(s, [{ text: soru, options: { fontSize: 15, bold: true, breakLine: true } },
        { text: cevap, options: { fontSize: 13, color: K.gri } }], { x: 8.25, y: y - 0.04, w: 4.48, h: 0.9 });
    });
    kaynak(s, "kanit/senaryo.txt · boyut ölçümü: 3.000.000 olay = 461.160.365 bayt (153,72 B/olay) · 365 gün saklama");
    s.addNotes(`(${AHMET}) Senaryo kartımız: ortalama 900, tepede 1.800 olay/s; kritik stok uyarısı 5 saniyede ekranda olmalı; olayların %1'i 30 dakikaya kadar geç geliyor; 365 gün saklıyoruz. Olay başına 153,72 baytı ölçtük; yılda 4,36 TB ham JSON, Parquet gzip ile 0,39 TB. Akışı tepeye göre planladık, çünkü uyarı en yoğun saatte lazım; depolamayı ortalamaya göre. Dört sorumuz var: iki akış, iki toplu. Sonraki iki slayt bu kartın bizi zorladığı iki karar.`);
  }

  // =====================================================================
  // 3. Karar 1: durum checkpoint'i yerel diske
  // =====================================================================
  pres.addSection({ title: "Kararlar" });
  {
    const s = basla("Kararlar", "KARAR 1 · Z8 · 5 SANİYE KURALI", "Durum checkpoint'ini S3'ten yerel diske aldık", AHMET);
    kutu(s, { x: 0.6, y: 1.85, w: 2.75, h: 1.55, fill: K.vurguAcik, ad: "s3" });
    yazi(s, "9,22 s", { x: 0.8, y: 1.98, w: 2.4, h: 0.75, fontSize: 40, bold: true, color: K.vurgu });
    yazi(s, "S3'te: stok yığını, ortanca", { x: 0.8, y: 2.78, w: 2.4, h: 0.5, fontSize: 13, color: K.metin });
    ok(s, 3.42, 2.62, 0.4, 0, K.gri);
    kutu(s, { x: 3.9, y: 1.85, w: 2.75, h: 1.55, fill: K.nane, ad: "yerel" });
    yazi(s, "0,86 s", { x: 4.1, y: 1.98, w: 2.4, h: 0.75, fontSize: 40, bold: true, color: K.yesil });
    yazi(s, "yerel diskte (Docker volume)", { x: 4.1, y: 2.78, w: 2.4, h: 0.5, fontSize: 13, color: K.metin });
    yazi(s, [
      { text: "Stok ve ciro 1 s tetikli durumlu sorgular; her yığın durumu commit ediyor. S3'te commit = kopyala + sil.", options: { bullet: true, breakLine: true } },
      { text: "Yalnız durum yerele taşındı; ham olay ve denetim yolu S3'te kaldı (10 s tetik).", options: { bullet: true, breakLine: true } },
      { text: "Payımız yok: üst sınır tekrarlarda 7,1–7,3 s; FAIR havuzları ve RocksDB düzeltmedi. 7.200 olay/s'de sınır aşılıyor.", options: { bullet: true } },
    ], { x: 0.6, y: 3.7, w: 6.05, h: 2.8, fontSize: 15, paraSpaceAfter: 8 });

    // Karma (çubuk + çizgi) grafik PowerPoint'te açılmıyor; 5 s sınırı eksenin tepesi olarak çizilir.
    s.addChart(pres.charts.BAR, [{ name: "Ölçülen (s)", labels: ["Stok ortanca", "Stok en çok", "Ciro ortanca", "Ciro en çok"],
      values: [3.21, 4.90, 2.57, 3.42] }], grafik({ x: 7.0, y: 1.8, w: 5.73, h: 4.3, barDir: "col", chartColors: [K.yesil2],
      barGapWidthPct: 60, title: "Uçtan uca gecikme, tepe yük (s) · üst çizgi = 5 s",
      valAxisMinVal: 0, valAxisMaxVal: 5, valAxisMajorUnit: 1, showValue: true, dataLabelFormatCode: "0.00",
      dataLabelPosition: "inEnd", dataLabelColor: K.beyaz, showLegend: false, valGridLine: { color: K.cizgi, size: 0.75 } }));
    yazi(s, "15 stok + 15 ciro denemesinin hepsi 5 s içinde API'de; tarayıcı 1 s'de bir okuduğu için ekranda en kötü ≈ 5,9 s.",
      { x: 7.0, y: 6.12, w: 5.73, h: 0.5, fontSize: 12, color: K.gri });
    kaynak(s, "kanit/akis/uctan-uca-uctan3-g.json · kanit/akis/ozet-*.json · kanit/akis/s3-checkpoint-denemesi.txt · araclar/uctan_uca.py");
    s.addNotes(`(${AHMET}) Kartı belirleyen koşul 5 saniye. İlk sürümde stok sorgusunun durum checkpoint'i S3'teydi: 1 saniyelik tetikle yığın başına ortanca 9,22 saniye sürdü, çünkü S3'te dosyayı commit etmek kopyalayıp silmek demek. Durumu yerel diske aldık, ortanca 0,86 saniyeye indi. Ham olaylar ve denetim yolu S3'te kaldı. Sonra uçtan uca ölçtük: tepe yükte bir satışın Kafka'ya yazılmasından pano API'sinde görünmesine kadar stok ortanca 3,21, en çok 4,90 saniye; ciro en çok 3,42. Dürüst olmak gerekirse payımız yok: tekrar koşularında üst sınır 7 saniyeyi aştı, 7.200 olay/s'de sınır aşılıyor. Üretimde hızlı sorgulara ayrı yürütücü ve disk gerekir.`);
  }

  // =====================================================================
  // 4. Karar 2: watermark 32 dk
  // =====================================================================
  {
    const s = basla("Kararlar", "KARAR 2 · Z8 · GEÇ GELEN VERİ", "Watermark 32 dk: tamlığı seçtik, gecikmeyi kabul ettik", MEHMET);
    s.addChart(pres.charts.BAR, [
      { name: "Watermark 12 dk", labels: ["Geç veri %1 (kart)", "Geç veri %30"], values: [0.57, 18.16] },
      { name: "Watermark 32 dk", labels: ["Geç veri %1 (kart)", "Geç veri %30"], values: [0, 0] },
    ], grafik({ x: 0.6, y: 1.8, w: 6.3, h: 4.7, barDir: "col", barGrouping: "clustered", barGapWidthPct: 70,
      chartColors: [K.vurgu, K.yesil2], title: "Ciroya girmeyen olay (%)", showValue: true,
      dataLabelFormatCode: "0.00", dataLabelPosition: "outEnd", valAxisMinVal: 0, valAxisMaxVal: 20,
      showLegend: true, legendPos: "b" }));
    kutu(s, { x: 7.3, y: 1.85, w: 5.43, h: 1.2, fill: K.acik, ad: "formul" });
    yazi(s, [{ text: "30 + 2 dk", options: { fontSize: 30, bold: true, color: K.yesil, breakLine: true } },
      { text: "karttaki en büyük gecikme + pay", options: { fontSize: 13, color: K.gri } }],
      { x: 7.5, y: 1.95, w: 5.1, h: 1.05 });
    yazi(s, [
      { text: "12 dk ile kartın %1'inde 206 olay ciroya girmedi (%0,57); kartın sınırı %0,1.", options: { bullet: true, breakLine: true } },
      { text: "Geç veri %30'a çıkınca 12 dk 6.525 olayı kaybetti (%18,16).", options: { bullet: true, breakLine: true } },
      { text: "32 dk ile iki oranda da kayıp 0.", options: { bullet: true, bold: true } },
    ], { x: 7.3, y: 3.25, w: 5.43, h: 1.75, fontSize: 15, paraSpaceAfter: 8 });
    kutu(s, { x: 7.3, y: 5.12, w: 5.43, h: 1.38, fill: K.vurguAcik, ad: "bedel" });
    yazi(s, [{ text: "Bedeli: ", options: { bold: true, color: K.vurgu } },
      { text: "kesin saatlik ciro 32 dk gecikiyor ve tekilleştirme durumu 32 dk'lık olayı tutuyor (≈ 406 MB/sorgu, hesap). Açık pencerenin ara toplamı yine her yığında panoya yansıyor." }],
      { x: 7.48, y: 5.22, w: 5.1, h: 1.2, fontSize: 13 });
    kaynak(s, "Aynı yük: 200 olay/s, 180 s, gecikme ≤ 30 dk · kanit/akis/ozet-{wm12g,wm32,gec30w12-g,gec30-g}.json · gecikme-*.csv");
    s.addNotes(`(${MEHMET}) İkinci karar watermark. Kart geç verinin 30 dakikaya kadar geldiğini söylüyor; 2 dakika pay ekleyip 32 dakika seçtik. Bunu ölçtük: aynı yükü 12 ve 32 dakikayla koşturduk. Kartın %1'lik geç verisinde 12 dakika 206 olayı, yani %0,57'yi kaçırdı; kartın kayıp sınırı %0,1. Geç veri %30'a çıkınca 12 dakikanın kaybı %18'e çıktı. 32 dakika iki durumda da sıfır. Bedeli: saatin kesin cirosu 32 dakika geç kesinleşiyor ve tekilleştirme durumu büyüyor; ama ara toplam her saniye panoya düştüğü için kullanıcı beklemiyor.`);
  }

  // =====================================================================
  // 5. Canlı gösterim
  // =====================================================================
  pres.addSection({ title: "Canlı gösterim" });
  {
    const s = basla("Canlı gösterim", "CANLI GÖSTERİM · Z9", "Sistem çalışırken: satış Kafka'dan panoya", MEHMET);
    const W = 5.55, H = W / (1300 / 1060);
    s.addImage({ path: path.join(KOK, "kanit", "pano", "pano-tepe.png"), x: 0.6, y: 1.8, w: W, h: H,
      altText: "Pano ekran görüntüsü: kritik stok ve saatlik ciro grafikleri", objectName: "pano" });
    s.addShape(S.RECTANGLE, { x: 0.6, y: 1.8, w: W, h: H, fill: { type: "none" }, line: { color: K.cizgi, width: 0.75 } });
    yazi(s, "Yedek görüntü: tepe-g koşusundan sonra (108.209 olay)", { x: 0.6, y: 1.8 + H + 0.08, w: W, h: 0.3, fontSize: 11, color: K.gri });
    const adimlar = [
      ["Konuyu aç", "kafka_deney.py konu --deney demo-g"],
      ["Akış işini başlat", "spark-submit is/akis_satis.py --deney demo-g"],
      ["Aynı satışı iki kez gönder", "kafka_deney.py dogrula --deney demo-g"],
      ["Üreticiyi çalıştır, panoyu aç", "uretici.py ... --hiz 50  ·  127.0.0.1:8050"],
    ];
    adimlar.forEach(([baslik, komut], i) => {
      const y = 1.85 + i * 0.86;
      s.addShape(S.OVAL, { x: 7.05, y, w: 0.46, h: 0.46, fill: { color: K.yesil }, line: { color: K.yesil } });
      yazi(s, String(i + 1), { x: 7.05, y, w: 0.46, h: 0.46, fontSize: 15, bold: true, color: K.beyaz, align: "center", valign: "middle" });
      yazi(s, [{ text: baslik, options: { fontSize: 15, bold: true, breakLine: true } },
        { text: komut, options: { fontSize: 11, fontFace: KOD, color: K.gri } }], { x: 7.7, y: y - 0.02, w: 5.03, h: 0.75 });
    });
    kutu(s, { x: 7.05, y: 5.4, w: 5.68, h: 1.1, fill: K.nane, ad: "izle" });
    yazi(s, [{ text: "Göreceğiniz: ", options: { bold: true, color: K.yesil } },
      { text: "sağ üstte \"Canlı\" şeridi, her saniye değişen ciro. Aynı satış iki kez gelse de stok 8'de, ciro 1.220 TL'de kalıyor. Servis p99: stok ≤ 3,53 ms, ciro ≤ 2,35 ms." }],
      { x: 7.22, y: 5.48, w: 5.35, h: 0.95, fontSize: 13 });
    kaynak(s, "kanit/demo-kafka-dogrulama.txt · kanit/pano/pano-tepe.png · komutların tamamı README'de");
    s.addNotes(`(${MEHMET}) Şimdi sistemi çalışırken gösteriyoruz. Önceden Docker'ı açıp üç terminal hazırlıyoruz. Konu açılıyor, Spark akış işi "Akış hazır" diyor. Doğrulama aracı aynı satışı, ID 2'yi, iki kez gönderiyor: stok 8'de, ciro 1.220 TL'de kalıyor, yani tekrar eden olay iki kez sayılmıyor. Sonra üreticiyi saniyede 50 olayla başlatıyoruz; panonun sağ üstünde "Canlı" yazıyor, ciro ve kritik stok her saniye değişiyor. Pano yalnız MongoDB'yi okuyor; iki sorgunun p99'u 4 milisaniyenin altında. Canlı gösterim aksarsa ekrandaki yedek görüntüye ya da ekran kaydına geçiyoruz.`);
  }

  // =====================================================================
  // 6. Kırılma 1: sürücü çökmesi
  // =====================================================================
  pres.addSection({ title: "Nerede kırılır?" });
  {
    const s = basla("Nerede kırılır?", "NEREDE KIRILIR? 1 · Z8, Z11", "Spark'ı veri gelirken kill -9 ile öldürdük", MEHMET);
    const satirlar = [
      [["7.513", "Kafka'nın onayladığı kayıt"], ["7.513", "ham Delta'daki kayıt"], "="],
      [["7.485", "tekil olay"], ["7.485", "ciroda sayılan olay"], "="],
      [["20 s", "kesinti; 2.706 olay ilk yığında"], ["55,7 s", "en büyük uyarı gecikmesi"], ""],
    ];
    satirlar.forEach(([a, b, isaret], i) => {
      const y = 1.85 + i * 1.33;
      [[a, 0.6], [b, 3.75]].forEach(([[sayi, etiket], x], j) => {
        const uyari = i === 2 && j === 1;
        kutu(s, { x, y, w: 2.75, h: 1.13, fill: uyari ? K.vurguAcik : K.acik, ad: `cokme-${i}-${j}` });
        yazi(s, sayi, { x: x + 0.2, y: y + 0.1, w: 2.4, h: 0.55, fontSize: 28, bold: true, color: uyari ? K.vurgu : K.yesil });
        yazi(s, etiket, { x: x + 0.2, y: y + 0.66, w: 2.45, h: 0.42, fontSize: 12, color: K.gri });
      });
      if (isaret) yazi(s, isaret, { x: 3.35, y: y + 0.3, w: 0.4, h: 0.5, fontSize: 26, bold: true, color: K.gri, align: "center" });
    });

    yazi(s, "Neden kayıp ve çift sayım yok?", { x: 7.0, y: 1.85, w: 5.73, h: 0.4, fontSize: 18, bold: true });
    const nedenler = [
      [fa.FaFloppyDisk, "Kafka ofseti ve durum aynı checkpoint'te; stok sorgusu 17. yığından devam etti"],
      [fa.FaCodeBranch, "Ham Delta yazımı: txnAppId + txnVersion = yığın numarası"],
      [fa.FaCodeMerge, "Olay günlüğü: siparis_id üzerinden MERGE"],
      [fa.FaDatabase, "MongoDB: sabit _id, mutlak değerle upsert (artırma değil)"],
    ];
    for (const [i, [Ikon, metin]] of nedenler.entries()) {
      const y = 2.42 + i * 0.86;
      s.addShape(S.OVAL, { x: 7.0, y, w: 0.56, h: 0.56, fill: { color: K.nane }, line: { color: K.nane } });
      s.addImage({ data: await ikon(Ikon, K.yesil), x: 7.13, y: y + 0.13, w: 0.3, h: 0.3, altText: "", objectName: "ikon-" + i });
      yazi(s, metin, { x: 7.75, y: y + 0.02, w: 4.98, h: 0.6, fontSize: 14, valign: "middle" });
    }
    kutu(s, { x: 7.0, y: 5.95, w: 5.73, h: 0.62, fill: K.nane, ad: "denetim" });
    yazi(s, [{ text: "Bağımsız denetim: ", options: { bold: true, color: K.yesil } },
      { text: "39 ciro penceresi ve 466 stok, Delta'dan sıfırdan hesaplananla birebir aynı." }],
      { x: 7.15, y: 5.95, w: 5.45, h: 0.62, fontSize: 13, valign: "middle" });
    kaynak(s, "kanit/kirilma-deneyi-cokme.txt · kanit/akis/ozet-cokme-g.json · araclar/cokme_deneyi.sh · Üretimde: otomatik yeniden başlatan küme modu + \"son yığın > 10 s önce\" alarmı");
    s.addNotes(`(${MEHMET}) Kırılma deneyimiz: veri akarken Spark sürücüsünü kill -9 ile öldürdük, 20 saniye sonra yeniden başlattık. Kafka 7.513 kaydı onaylamıştı; ham Delta'da tam 7.513 kayıt var. 7.485 tekil olayın hepsi ciroda tam bir kez sayıldı. Bedeli gecikme: biriken 2.706 olay ilk yığında işlendi, kesinti boyunca uyarı gecikmesi 55,7 saniyeye çıktı. Çift sayım olmamasının dört nedeni sağda: ofset ve durum aynı checkpoint'te, Delta yazımı yığın numarasıyla idempotent, olay günlüğü MERGE ile, MongoDB'ye artırma değil mutlak değer yazıyoruz. Bunu bağımsız denetimle doğruladık. Üretimde sürücüyü otomatik yeniden başlatan küme modu ve "son yığın 10 saniyeden eski" alarmı gerekir.`);
  }

  // =====================================================================
  // 7. Kırılma 2 ve 3
  // =====================================================================
  {
    const s = basla("Nerede kırılır?", "NEREDE KIRILIR? 2 VE 3 · Z4, Z7, Z11", "Kafka'yı durdurduk, toplu yazmayı yarıda kestik", SEMIH);
    const L = 0.6, R = 6.83, W = 5.9, Y = 1.82, H = 4.72;
    kutu(s, { x: L, y: Y, w: W, h: H, fill: K.acik, ad: "kafka-kart" });
    yazi(s, [{ text: "Kafka kesintisi · tek broker", options: { fontSize: 18, bold: true, breakLine: true } },
      { text: "docker compose stop kafka, üretici 50 olay/s yazarken", options: { fontSize: 12, color: K.gri, fontFace: FONT } }],
      { x: L + 0.25, y: Y + 0.2, w: W - 0.5, h: 0.75 });
    [["50,04 s", "sağlıklı hâle dönüş"], ["44,57 s", "en büyük uyarı gecikmesi"], ["0", "başarısız kayıt"]].forEach(([sayi, etiket], i) => {
      const x = L + 0.25 + i * 1.85;
      yazi(s, [{ text: sayi, options: { fontSize: 26, bold: true, color: i === 2 ? K.yesil : K.vurgu, breakLine: true } },
        { text: etiket, options: { fontSize: 12, color: K.gri } }], { x, y: Y + 1.1, w: 1.75, h: 1.0 });
    });
    yazi(s, [
      { text: "Üretici \"Connection refused\" aldı, sonra kendiliğinden yeniden bağlandı.", options: { bullet: true, breakLine: true } },
      { text: "6.010 onay = 6.010 ham kayıt; 5.986 tekil olayın hepsi ciroda; 37 pencere ve 449 stok Delta ile eşleşti.", options: { bullet: true } },
    ], { x: L + 0.25, y: Y + 2.25, w: W - 0.5, h: 1.6, fontSize: 14, paraSpaceAfter: 6 });
    yazi(s, [{ text: "Üretimde: ", options: { bold: true, color: K.yesil } }, { text: "3 broker, RF=3, min.insync.replicas=2" }],
      { x: L + 0.25, y: Y + H - 0.62, w: W - 0.5, h: 0.4, fontSize: 14 });

    kutu(s, { x: R, y: Y, w: W, h: H, fill: K.acik, ad: "atomik-kart" });
    yazi(s, [{ text: "Yazarken sürücüyü öldürdük", options: { fontSize: 18, bold: true, breakLine: true } },
      { text: "2.988.181 olayı overwrite ederken, ilk görev dosyası S3'te görününce", options: { fontSize: 12, color: K.gri } }],
      { x: R + 0.25, y: Y + 0.2, w: W - 0.5, h: 0.75 });
    const bas = (t) => ({ text: t, options: { bold: true, fill: { color: K.nane }, color: K.metin } });
    s.addTable([
      [bas(""), bas("Delta"), bas("Çıplak Parquet")],
      ["Okunan satır", { text: "2.988.181 (değişmedi)", options: { color: K.yesil, bold: true } }, { text: "okunamıyor", options: { color: K.vurgu, bold: true } }],
      ["Tablo sürümü", "0'da kaldı", "—"],
      ["Geride kalan", "16 yetim dosya (VACUUM siler)", "yalnız _temporary/"],
    ], { x: R + 0.25, y: Y + 1.1, w: W - 0.5, colW: [1.4, 2.4, 1.6], fontFace: FONT, fontSize: 13, color: K.metin,
      fill: { color: K.beyaz }, border: { type: "solid", pt: 0.75, color: K.cizgi }, rowH: 0.48, valign: "middle", margin: 0.06 });
    yazi(s, "S3'te atomik yeniden adlandırma yok. Tablo biçimi olmasaydı yarıda kalan overwrite dünkü tabloyu da silerdi; Delta'da okuyucu yalnız commit'lenmiş dosyaları görür.",
      { x: R + 0.25, y: Y + 3.25, w: W - 0.5, h: 1.3, fontSize: 14 });
    kaynak(s, "kanit/kirilma-deneyi-kesinti-g.txt · kanit/atomik/kesme-deneyi.txt · araclar/kesme_bekle.py");
    s.addNotes(`(${SEMIH}) İki kırılma daha denedik. Solda: üretici saniyede 50 olay yazarken tek broker'lı Kafka'yı durdurduk. Üretici bağlantı hatası aldı ve kendisi yeniden bağlandı; hiç kayıt kaybolmadı, 6.010 onaylı kaydın hepsi ham Delta'da. Sistem 50 saniyede toparlandı ama o sürede uyarı gecikmesi 44 saniyeye çıktı; tek broker bu yüzden üretimde kabul edilemez, 3 broker ve RF 3 gerekir. Sağda toplu tarafta yazma sırasında sürücüyü öldürdük. Delta tablosu sürüm 0'da kaldı ve okuyucu 2.988.181 satırı eksiksiz görmeye devam etti; çıplak Parquet ise okunamaz hâle geldi. Bunun nedeni S3'te atomik yeniden adlandırma olmaması.`);
  }

  // =====================================================================
  // 8. Analizden bir bulgu
  // =====================================================================
  pres.addSection({ title: "Bulgu" });
  {
    const s = basla("Bulgu", "ANALİZDEN BİR BULGU · Z10", "En çok satan ürün Kafka anahtarımızı belirledi", SEMIH);
    const ilk10 = fs.readFileSync(path.join(KOK, "kanit", "toplu", "ilk10-urun.csv"), "utf8").trim().split(/\r?\n/).slice(1)
      .map((r) => r.split(","));
    s.addChart(pres.charts.BAR, [{ name: "Satış adedi", labels: ilk10.map((r) => `Ürün ${r[0]} · ${r[1]}`),
      values: ilk10.map((r) => Number(r[3])) }], grafik({ x: 0.6, y: 1.85, w: 6.6, h: 4.7, barDir: "bar",
      chartColors: [K.yesil2], title: "Satış adedi, ilk 10 ürün (24 Kasım–7 Aralık 2026)", showValue: true,
      dataLabelFormatCode: "#,##0", dataLabelPosition: "outEnd", catAxisOrientation: "maxMin", valAxisHidden: true,
      valAxisMinVal: 0, valAxisMaxVal: 1900000,
      valGridLine: { style: "none" }, showLegend: false, barGapWidthPct: 45 }));
    yazi(s, "Ürün 1, ikinci ürünün 2,14 katı satıyor; satışlar birkaç üründe yoğunlaşıyor (Zipf). Anahtar urun_id olsaydı ürün 1'in bütün olayları tek Kafka bölümüne düşerdi.",
      { x: 7.6, y: 1.85, w: 5.13, h: 1.0, fontSize: 15 });
    s.addChart(pres.charts.BAR, [{ name: "En dolu bölüm / ortalama", labels: ["urun_id", "magaza_id", "magaza_id:urun_id"],
      values: [2.04, 1.73, 1.05] }], grafik({ x: 7.6, y: 2.95, w: 5.13, h: 2.2, barDir: "bar",
      chartColors: [K.vurgu], title: "En dolu bölüm / ortalama (8 bölüm)", showValue: true,
      dataLabelFormatCode: "0.00", dataLabelPosition: "outEnd", catAxisOrientation: "maxMin", valAxisHidden: true,
      valGridLine: { style: "none" }, showLegend: false, valAxisMinVal: 0, valAxisMaxVal: 2.5, barGapWidthPct: 45 }));
    kutu(s, { x: 7.6, y: 5.3, w: 5.13, h: 1.25, fill: K.nane, ad: "anahtar-karar" });
    yazi(s, [{ text: "Karar: ", options: { bold: true, color: K.yesil } },
      { text: "bileşik anahtar mağaza:ürün → 1,05. Bedeli: ürünün zincir genelindeki sırası kayboldu; stok ve ciro toplama olduğu için sonuç değişmiyor." }],
      { x: 7.78, y: 5.38, w: 4.8, h: 1.1, fontSize: 13 });
    kaynak(s, "kanit/toplu/ilk10-urun.csv (2.988.181 temiz olay) · kanit/kafka-bolum-olcumu.json · İkinci bulgu: iade oranı bütün mağazalarda %4,32–4,66 arasında");
    s.addNotes(`(${SEMIH}) Toplu analizden bir bulgu: iki haftalık veride en çok satan ürün, ürün 1, 1,5 milyon adetle ikinci ürünün 2,14 katı satıyor; satışlar birkaç üründe yoğunlaşıyor. Bu bulgu akış tarafını da etkiledi: Kafka anahtarı urun_id olsaydı ürün 1'in bütün olayları tek bölüme düşerdi. Gerçek Kafka'da aynı 10.000 olayla ölçtük: urun_id ile en dolu bölüm ortalamanın 2,04 katı, magaza_id ile 1,73, bileşik anahtarla 1,05. Bu yüzden mağaza:ürün anahtarını seçtik. Bedeli ürünün zincir genelindeki sırasının kaybolması, ama stok ve ciro toplama olduğu için sıra sonucu değiştirmiyor.`);
  }

  // =====================================================================
  // 9. Kapanış
  // =====================================================================
  pres.addSection({ title: "Kapanış" });
  {
    const s = pres.addSlide({ masterName: "KOYU", sectionTitle: "Kapanış" });
    yazi(s, "ÖZET", { x: 0.6, y: 0.5, w: 6, h: 0.3, fontSize: 12, bold: true, color: K.naneKoyu, charSpacing: 1 });
    yazi(s, "Sorular", { x: 0.6, y: 0.85, w: 6, h: 1.0, fontSize: 48, bold: true, color: K.beyaz });
    const sonuc = [
      ["5 s sınırını durum deposunun yeri belirledi", "S3'te 9,22 s → yerel diskte 0,86 s; tepe yükte uçtan uca en çok 4,90 s"],
      ["Watermark 32 dk geç veri kaybını sıfırladı", "12 dk ile kayıp %0,57 (kart) ve %18,16 (%30 geç veri)"],
      ["Çökmede ve Kafka kesintisinde her olay tam bir kez sayıldı", "onaylanan = ham Delta; tekil olay = ciro; denetim birebir"],
    ];
    sonuc.forEach(([b, a], i) => {
      const y = 2.25 + i * 1.2;
      s.addShape(S.OVAL, { x: 0.6, y: y + 0.04, w: 0.5, h: 0.5, fill: { color: K.yesil2 }, line: { color: K.yesil2 } });
      yazi(s, String(i + 1), { x: 0.6, y: y + 0.04, w: 0.5, h: 0.5, fontSize: 16, bold: true, color: K.beyaz, align: "center", valign: "middle" });
      yazi(s, [{ text: b, options: { fontSize: 18, bold: true, color: K.beyaz, breakLine: true } },
        { text: a, options: { fontSize: 14, color: K.naneKoyu } }], { x: 1.35, y, w: 11.3, h: 0.95 });
    });
    yazi(s, [
      { text: "Depo: ", options: { color: K.naneKoyu } }, { text: UYELER.depo, options: { color: K.beyaz, breakLine: true } },
      { text: "Teslim etiketi: ", options: { color: K.naneKoyu } }, { text: commit, options: { color: K.beyaz, fontFace: KOD, breakLine: true } },
      { text: "Bütün ölçümler kanit/olcumler.csv · deney komutları dokuman/DENEYLER.md", options: { color: K.naneKoyu } },
    ], { x: 0.6, y: 5.85, w: 12.1, h: 1.0, fontSize: 13 });
    s.addNotes(`(${AHMET}) Üç sonucumuz: 5 saniyelik sınırı durum deposunun yeri belirledi ve tepe yükte sınıra yakınız; watermark'ı karttaki 30 dakikalık gecikmeye göre seçtik ve geç veri kaybını sıfırladık; hat çökmede ve Kafka kesintisinde her olayı tam bir kez saydı. Kod, kanıtlar ve bütün ölçümler depoda. Sorularınızı alalım. Soru hangi bölüme gelirse gelsin her birimiz cevaplayabiliriz.`);
  }

  // =====================================================================
  // 10. Ek: biçim ve join (sorular için)
  // =====================================================================
  pres.addSection({ title: "Ek" });
  {
    const s = basla("Ek", "EK · Z2, Z5 · SORULAR İÇİN", "Toplu hattaki iki ölçüm: dosya biçimi ve join", SEMIH);
    s.addChart(pres.charts.BAR, [{ name: "Sorgu süresi (s)",
      labels: ["JSON · 420,9 MB", "Parquet snappy · 52,1 MB", "Parquet zstd · 38,9 MB", "Parquet gzip · 38,0 MB"],
      values: [1.699, 0.447, 0.320, 0.314] }], grafik({ x: 0.6, y: 1.85, w: 5.9, h: 3.9, barDir: "bar",
      chartColors: [K.yesil2], title: "Aynı sorgunun süresi (s), 3 tekrar ortalaması", showValue: true,
      dataLabelFormatCode: "0.000", dataLabelPosition: "outEnd", catAxisOrientation: "maxMin", valAxisHidden: true,
      valAxisMinVal: 0, valAxisMaxVal: 2.1,
      valGridLine: { style: "none" }, showLegend: false, barGapWidthPct: 45 }));
    yazi(s, [{ text: "Parquet gzip: ", options: { bold: true, color: K.yesil } },
      { text: "JSON'un %9'u kadar yer, sorgu 5,4 kat hızlı. Gzip Parquet'te bölünebilir: sütun blokları ayrı sıkıştırılır." }],
      { x: 0.6, y: 5.85, w: 5.9, h: 0.75, fontSize: 13 });
    s.addChart(pres.charts.BAR, [
      { name: "Sort-merge", labels: ["İlk 10 ürün", "İade oranı"], values: [0.870, 1.165] },
      { name: "Broadcast", labels: ["İlk 10 ürün", "İade oranı"], values: [0.459, 0.441] },
    ], grafik({ x: 6.83, y: 1.85, w: 5.9, h: 3.9, barDir: "col", barGrouping: "clustered", barGapWidthPct: 70,
      chartColors: [K.griCubuk, K.yesil2], title: "Join süresi (s), 3 tekrar ortalaması", showValue: true,
      dataLabelFormatCode: "0.000", dataLabelPosition: "outEnd", valAxisMinVal: 0, valAxisMaxVal: 1.4,
      showLegend: true, legendPos: "b" }));
    yazi(s, [{ text: "Broadcast: ", options: { bold: true, color: K.yesil } },
      { text: "1,89–2,64 kat hızlı; büyük tarafın shuffle'ı kalkıyor. AQE ölçüm sırasında kapalıydı." }],
      { x: 6.83, y: 5.85, w: 5.9, h: 0.75, fontSize: 13 });
    kaynak(s, "2.988.181 temiz olay, her ölçüm 3 tekrar · kanit/toplu/olcumler.csv · explain-*.txt");
    s.addNotes(`(${SEMIH}) Soru gelirse diye ek slayt. Solda dosya biçimi: aynı 2,99 milyon olayı dört biçimde yazıp aynı sorguyu çalıştırdık. Parquet gzip JSON'un %9'u kadar yer kaplıyor ve 5,4 kat hızlı. Sağda join: boyut tabloları küçük olduğu için broadcast join sort-merge'den 1,9 ile 2,6 kat hızlı; explain çıktısında büyük tarafın Exchange'i kalkıyor.`);
  }

  fs.mkdirSync(path.dirname(CIKTI), { recursive: true });
  // Klasör kayıtları olmadan yaz: bazı bulut depolarında bu kayıtlar dosyanın açılmasını bozuyor.
  // (JSZip'te klasörü silmek içindekileri de siler; bu yüzden yalnız dosyaları yeni bir zip'e kopyalıyoruz.)
  const kaynakZip = await JSZip.loadAsync(await pres.write({ outputType: "nodebuffer" }));
  const yeni = new JSZip();
  for (const ad of Object.keys(kaynakZip.files)) {
    if (!kaynakZip.files[ad].dir) yeni.file(ad, await kaynakZip.files[ad].async("nodebuffer"), { createFolders: false });
  }
  fs.writeFileSync(CIKTI, await yeni.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  console.log("Yazıldı: " + path.relative(KOK, CIKTI) + " · teslim: " + commit);
}

main().catch((e) => { console.error(e); process.exit(1); });
