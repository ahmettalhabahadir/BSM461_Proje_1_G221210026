const sec = (id) => document.getElementById(id);
const para = new Intl.NumberFormat("tr-TR", { style: "currency", currency: "TRY" });
const sayi = new Intl.NumberFormat("tr-TR");
const saat = new Intl.DateTimeFormat("tr-TR", {
  timeZone: "Europe/Istanbul", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit",
});
const saatDakika = new Intl.DateTimeFormat("tr-TR", { timeZone: "Europe/Istanbul", hour: "2-digit", minute: "2-digit" });
const KIMLIK = /^[a-z0-9][a-z0-9-]{0,39}$/;
const CANLI_SINIR_MS = 15000;   // son yazma bundan yeniyse akış "canlı" sayılır

const url = new URL(window.location.href);
const deneySec = sec("deney");
const magazaSec = sec("magaza");
let filtre = {
  deney: KIMLIK.test(url.searchParams.get("deney") || "") ? url.searchParams.get("deney") : "",
  magaza: url.searchParams.get("magaza_id") || "",
};
let istek;
let sonBasari;
let listeImzasi = "";

for (let i = 1; i <= 20; i += 1) magazaSec.add(new Option("Mağaza " + i, String(i)));
magazaSec.value = filtre.magaza;
if (magazaSec.value !== filtre.magaza) filtre.magaza = "";

// ---------- durum şeridi ----------
function durumYaz(tur, metin, not) {
  const kutu = sec("durum");
  kutu.className = "durum" + (tur ? " " + tur : "");
  sec("durum-metin").textContent = metin;
  const notKutu = sec("durum-not");
  notKutu.hidden = !not;
  notKutu.replaceChildren();
  if (not) {
    // not içindeki `kod` parçaları <code> olarak yazılır (textContent ile, HTML yok)
    not.split("`").forEach((parca, i) => {
      if (!parca) return;
      if (i % 2) { const c = document.createElement("code"); c.textContent = parca; notKutu.append(c); }
      else notKutu.append(parca);
    });
  }
}

function sureMetni(ms) {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return s + " sn önce";
  if (s < 3600) return Math.round(s / 60) + " dk önce";
  return null;
}

// ---------- tablo ----------
function tablo(govde, satirlar, bosMesaji) {
  const grup = document.createDocumentFragment();
  for (const satir of satirlar) {
    const tr = document.createElement("tr");
    satir.forEach((deger) => { tr.insertCell().textContent = deger; });
    grup.append(tr);
  }
  if (!satirlar.length) {
    const hucre = document.createElement("tr").insertCell();
    hucre.colSpan = 3;
    hucre.className = "bos";
    hucre.textContent = bosMesaji;
    grup.append(hucre.parentElement);
  }
  govde.replaceChildren(grup);
}

// ---------- grafik ----------
const SVG = "http://www.w3.org/2000/svg";
const balon = sec("balon");

function svgOge(ad, nitelik, metin) {
  const oge = document.createElementNS(SVG, ad);
  for (const [k, v] of Object.entries(nitelik)) oge.setAttribute(k, v);
  if (metin !== undefined) oge.textContent = metin;
  return oge;
}

function balonGoster(b, x, y) {
  balon.replaceChildren();
  const ust = document.createElement("span"); ust.textContent = b.baslik;
  const deger = document.createElement("b"); deger.textContent = b.deger;
  balon.append(ust, deger);
  if (b.alt) { const alt = document.createElement("span"); alt.textContent = b.alt; balon.append(alt); }
  balon.hidden = false;
  const g = balon.offsetWidth, y2 = balon.offsetHeight;
  balon.style.left = Math.min(x + 14, window.innerWidth - g - 8) + "px";
  balon.style.top = Math.min(y + 14, window.innerHeight - y2 - 8) + "px";
}

// Yatay çubuk grafik: satirlar = [{etiket, deger, metin, vurgu, balon}]; değer ≤ 0 ise çubuk çizilmez.
function cubukGrafik(svg, satirlar) {
  const G = svg.clientWidth || 560, sol = 96, sag = 150, satir = 22;   // gerçek genişlik: yazılar ölçeklenmez
  const enBuyuk = Math.max(1, ...satirlar.map((s) => s.deger));
  const yukseklik = satirlar.length ? satirlar.length * satir + 4 : 0;
  svg.setAttribute("viewBox", `0 0 ${G} ${yukseklik}`);
  svg.style.height = yukseklik + "px";
  svg.replaceChildren();
  satirlar.forEach((s, i) => {
    const y = i * satir + 2;
    const w = Math.max(0, s.deger) / enBuyuk * (G - sol - sag);
    const grup = svgOge("g", { class: "satir", tabindex: "0", "aria-label": `${s.etiket}: ${s.metin}` });
    grup.append(
      svgOge("rect", { class: "vur", x: 0, y, width: G, height: satir }),
      svgOge("text", { x: sol - 8, y: y + 15, "text-anchor": "end" }, s.etiket),
      svgOge("rect", { x: sol, y: y + 3, width: w, height: satir - 7, rx: 3, class: s.vurgu ? "cubuk vurgu" : "cubuk" }),
      svgOge("text", { x: sol + w + 6, y: y + 15 }, s.metin),
    );
    grup.addEventListener("pointermove", (e) => balonGoster(s.balon, e.clientX, e.clientY));
    grup.addEventListener("pointerleave", () => { balon.hidden = true; });
    grup.addEventListener("focus", () => { const r = grup.getBoundingClientRect(); balonGoster(s.balon, r.left + sol + w, r.top); });
    grup.addEventListener("blur", () => { balon.hidden = true; });
    svg.append(grup);
  });
  if (satirlar.length) svg.append(svgOge("line", { x1: sol, x2: sol, y1: 0, y2: yukseklik - 2, class: "eksen" }));
}

// Eşiğin en çok altındaki ürün en üstte (açık = eşik − stok); grafik ve tablo aynı sırayı kullanır.
const eksiklik = (s) => s.esik - s.stok;
const stokSirala = (kritik) => [...kritik].sort((a, b) => eksiklik(b) - eksiklik(a) || a.urun_id - b.urun_id);

function stokCiz(kritik) {
  const enKotu = kritik.slice(0, 12);
  const eksi = kritik.filter((s) => s.stok < 0).length;
  sec("stok-ozet").textContent = kritik.length
    ? `${sayi.format(kritik.length)} ürün eşiğin altında` + (kritik.length > 12 ? " · grafikte eşiğin en çok altındaki 12'si" : "")
    : "Eşiğin altında ürün yok.";
  sec("stok-anahtar").hidden = !enKotu.some((s) => s.stok < 0);
  cubukGrafik(sec("stok-grafik"), enKotu.map((s) => ({
    etiket: "Ürün " + s.urun_id, deger: s.esik - s.stok, vurgu: s.stok < 0,
    metin: `stok ${sayi.format(s.stok)} · eşik ${sayi.format(s.esik)}`,
    balon: { baslik: "Ürün " + s.urun_id, deger: `stok ${sayi.format(s.stok)}`,
             alt: `eşik ${sayi.format(s.esik)} · eşiğin ${sayi.format(s.esik - s.stok)} altında` },
  })));
  const kutu = sec("k-kritik");
  kutu.textContent = sayi.format(kritik.length) + (kritik.length >= 500 ? "+" : "");
  const eksiKutu = sec("k-eksi");
  eksiKutu.textContent = sayi.format(eksi);
  eksiKutu.classList.toggle("uyari", eksi > 0);
}

function saatAraligi(s) {
  return `${saatDakika.format(new Date(s.baslangic))}–${saatDakika.format(new Date(s.bitis || new Date(s.baslangic).getTime() + 3600000))}`;
}

function ciroCiz(satirlar) {
  const ozet = sec("ciro-ozet");
  if (!satirlar.length) {
    ozet.textContent = "Bu seçim için ciro henüz yok.";
    cubukGrafik(sec("ciro-grafik"), []);
    for (const id of ["k-ciro", "k-olay"]) sec(id).textContent = "–";
    return;
  }
  const sonSaat = satirlar[0].baslangic;
  const son = satirlar.filter((s) => s.baslangic === sonSaat).sort((a, b) => b.net_kurus - a.net_kurus);
  const toplam = son.reduce((t, s) => t + s.net_kurus, 0);
  const olay = son.reduce((t, s) => t + (s.olay_sayisi || 0), 0);
  const aralik = saatAraligi(son[0]);
  let cizilecek;
  if (filtre.magaza) {
    cizilecek = satirlar.slice(0, 12).reverse().map((s) => ({
      etiket: saat.format(new Date(s.baslangic)), deger: s.net_kurus, metin: para.format(s.net_kurus / 100),
      balon: { baslik: `Mağaza ${s.magaza_id} · ${saat.format(new Date(s.baslangic))}`, deger: para.format(s.net_kurus / 100),
               alt: s.olay_sayisi ? `${sayi.format(s.olay_sayisi)} olay` : "" },
    }));
    ozet.textContent = `Mağaza ${filtre.magaza} · son ${cizilecek.length} saat, eskiden yeniye`;
    sec("k-ciro-ad").textContent = `Mağaza ${filtre.magaza} · ${aralik} net ciro`;
    sec("k-olay-ad").textContent = `Mağaza ${filtre.magaza} · ${aralik} olay`;
  } else {
    cizilecek = son.map((s) => ({
      etiket: "Mağaza " + s.magaza_id, deger: s.net_kurus, metin: para.format(s.net_kurus / 100),
      balon: { baslik: `Mağaza ${s.magaza_id} · ${aralik}`, deger: para.format(s.net_kurus / 100),
               alt: `zincirin %${sayi.format(Math.round(1000 * s.net_kurus / (toplam || 1)) / 10)}'i` +
                    (s.olay_sayisi ? ` · ${sayi.format(s.olay_sayisi)} olay` : "") },
    }));
    ozet.textContent = `${saat.format(new Date(sonSaat))} saati · ${son.length} mağaza, büyükten küçüğe`;
    sec("k-ciro-ad").textContent = `Zincir · ${aralik} net ciro`;
    sec("k-olay-ad").textContent = `Zincir · ${aralik} olay`;
  }
  sec("k-ciro").textContent = para.format(toplam / 100);
  sec("k-olay").textContent = sayi.format(olay);
  cubukGrafik(sec("ciro-grafik"), cizilecek);
}

function temizle() {
  stokCiz([]);
  ciroCiz([]);
  sec("k-kritik").textContent = "–";
  sec("k-eksi").textContent = "–";
  tablo(sec("stok"), [], "Veri yok.");
  tablo(sec("ciro"), [], "Veri yok.");
}

// ---------- veri ----------
async function guncelle(zorla) {
  if (!filtre.deney) {
    durumYaz("", "Henüz çalıştırma yok",
      "MongoDB'de hiç sonuç yok. Spark akış işini (`spark-submit is/akis_satis.py --deney demo`) ve üreticiyi başlatın; ilk yığından sonra çalıştırma listede görünür.");
    return;
  }
  if (istek && !zorla) return;          // önceki okuma sürüyorsa üst üste istek açma
  if (istek) istek.abort();
  const denetim = new AbortController();
  istek = denetim;
  const sorgu = new URLSearchParams({ deney: filtre.deney });
  if (filtre.magaza) sorgu.set("magaza_id", filtre.magaza);
  try {
    const yanit = await fetch("/api/pano?" + sorgu, { signal: denetim.signal });
    const veri = await yanit.json();
    if (!yanit.ok) throw new Error(veri.hata);
    sonBasari = new Date();
    document.querySelector("main").classList.remove("yukleniyor");
    if (!veri.hazir) {
      temizle();
      durumYaz("", "Bu çalıştırmada veri yok",
        `"${filtre.deney}" kimliğiyle henüz sonuç yazılmadı. Akış işi \`--deney ${filtre.deney}\` ile çalışıyorsa ilk yığından sonra burada görünür.`);
      return;
    }
    const yas = veri.son_yazma ? new Date(veri.simdi) - new Date(veri.son_yazma) : Infinity;
    if (yas <= CANLI_SINIR_MS) {
      durumYaz("canli", `Canlı · son yazma ${sureMetni(yas)}`);
    } else {
      const ne = veri.son_yazma ? (sureMetni(yas) || saat.format(new Date(veri.son_yazma))) : "bilinmiyor";
      durumYaz("", `Akış durmuş · son yazma ${ne}`,
        "Bu çalıştırmaya yeni veri gelmiyor; gördüğünüz değerler son durumu. Değerlerin canlı değişmesi için üreticiyi ve Spark akış işini aynı çalıştırma kimliğiyle başlatın (README, Çalıştırma).");
    }
    const kritik = stokSirala(veri.kritik_stok);
    stokCiz(kritik);
    tablo(sec("stok"), kritik.map((s) => ["Ürün " + s.urun_id, sayi.format(s.stok), sayi.format(s.esik)]),
      "Kritik stokta ürün yok.");
    ciroCiz(veri.saatlik_ciro);
    tablo(sec("ciro"), veri.saatlik_ciro.map((s) =>
      [saat.format(new Date(s.baslangic)), "Mağaza " + s.magaza_id, para.format(s.net_kurus / 100)]),
      "Bu seçim için ciro henüz yok.");
    history.replaceState(null, "", "?" + sorgu);
  } catch (hata) {
    if (hata.name !== "AbortError") {
      durumYaz("hata", "Okunamadı: " + (hata.message || "sunucu yanıt vermiyor"),
        sonBasari ? `Ekrandaki değerler ${saat.format(sonBasari)} okumasından.` : "");
    }
  } finally {
    if (istek === denetim) istek = null;
  }
}

// Çalıştırma listesi: açılışta ve 15 s'de bir; liste değişmedikçe açık menüyü bozmamak için yeniden kurulmaz.
async function deneyleriYukle() {
  let liste = [];
  try {
    const yanit = await fetch("/api/deneyler");
    if (yanit.ok) liste = (await yanit.json()).deneyler;
  } catch (hata) {
    return;   // liste alınamazsa pano mevcut seçimle çalışmaya devam eder
  }
  if (!filtre.deney && liste.length) filtre.deney = liste[0].deney;
  const imza = filtre.deney + "|" + liste.map((d) => d.deney).join(",");
  if (imza === listeImzasi) return;
  listeImzasi = imza;
  const secenekler = liste.map((d) => new Option(`${d.deney}   (son yazma ${saat.format(new Date(d.son))})`, d.deney));
  if (filtre.deney && !liste.some((d) => d.deney === filtre.deney)) {
    secenekler.unshift(new Option(`${filtre.deney}   (veri yok)`, filtre.deney));
  }
  if (!secenekler.length) secenekler.push(new Option("Henüz çalıştırma yok", ""));
  deneySec.replaceChildren(...secenekler);
  deneySec.value = filtre.deney;
}

function secimDegisti() {
  filtre = { deney: deneySec.value, magaza: magazaSec.value };
  balon.hidden = true;
  document.querySelector("main").classList.add("yukleniyor");   // eski çizim soluk kalır, yeni veri gelince netleşir
  guncelle(true);
}
deneySec.addEventListener("change", secimDegisti);
magazaSec.addEventListener("change", secimDegisti);

deneyleriYukle().then(() => guncelle(true));
setInterval(guncelle, 1000);           // 5 s uyarı bütçesi: ekranda görünme = API'de görünme + en fazla 1 s
setInterval(deneyleriYukle, 15000);
