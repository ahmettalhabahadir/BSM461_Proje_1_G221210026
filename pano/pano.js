const sec = (id) => document.getElementById(id);
const para = new Intl.NumberFormat("tr-TR", { style: "currency", currency: "TRY" });
const saat = new Intl.DateTimeFormat("tr-TR", {
  timeZone: "Europe/Istanbul", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit",
});
const url = new URL(window.location.href);
const deney = sec("deney");
const magaza = sec("magaza");
const durum = sec("durum");
const stok = sec("stok");
const ciro = sec("ciro");
let istek;
let sonBasari;

for (let i = 1; i <= 20; i += 1) {
  magaza.add(new Option("Mağaza " + i, String(i)));
}
deney.value = url.searchParams.get("deney") || "demo";
magaza.value = url.searchParams.get("magaza_id") || "";
if (!sec("filtre").checkValidity()) deney.value = "demo";
let filtre = { deney: deney.value, magaza: magaza.value };

function tablo(tabloGovde, satirlar, bosMesaji) {
  const satirGrubu = document.createDocumentFragment();
  for (const satir of satirlar) {
    const tr = document.createElement("tr");
    satir.forEach((deger) => {
      const hucre = tr.insertCell();
      hucre.textContent = deger;
    });
    satirGrubu.append(tr);
  }
  if (!satirlar.length) {
    const tr = document.createElement("tr");
    const hucre = tr.insertCell();
    hucre.colSpan = 3;
    hucre.className = "bos";
    hucre.textContent = bosMesaji;
    satirGrubu.append(tr);
  }
  tabloGovde.replaceChildren(satirGrubu);
}

const SVG = "http://www.w3.org/2000/svg";
const sayi = new Intl.NumberFormat("tr-TR");

function svgOge(ad, nitelik, metin) {
  const oge = document.createElementNS(SVG, ad);
  for (const [k, v] of Object.entries(nitelik)) oge.setAttribute(k, v);
  if (metin !== undefined) oge.textContent = metin;
  return oge;
}

// Yatay çubuk grafik: satirlar = [{etiket, deger, metin, vurgu}]; değer ≤ 0 ise çubuk çizilmez.
function cubukGrafik(svg, satirlar) {
  const G = svg.clientWidth || 560, sol = 96, sag = 150, satir = 20;   // yazılar ölçeklenmesin diye gerçek genişlik
  const enBuyuk = Math.max(1, ...satirlar.map((s) => s.deger));
  svg.setAttribute("viewBox", `0 0 ${G} ${Math.max(1, satirlar.length) * satir + 4}`);
  svg.replaceChildren();
  satirlar.forEach((s, i) => {
    const y = i * satir + 2;
    const w = Math.max(0, s.deger) / enBuyuk * (G - sol - sag);
    svg.append(svgOge("text", { x: sol - 8, y: y + 13, "text-anchor": "end" }, s.etiket));
    svg.append(svgOge("rect", { x: sol, y: y + 2, width: w, height: satir - 6, rx: 2,
                                class: s.vurgu ? "cubuk vurgu" : "cubuk" }));
    svg.append(svgOge("text", { x: sol + w + 6, y: y + 13 }, s.metin));
  });
  svg.append(svgOge("line", { x1: sol, x2: sol, y1: 0, y2: Math.max(1, satirlar.length) * satir + 2, class: "eksen" }));
}

function stokCiz(kritik) {
  const enKotu = kritik.slice(0, 12);
  sec("stok-ozet").textContent = kritik.length
    ? `${sayi.format(kritik.length)} ürün eşiğin altında` + (kritik.length > 12 ? " · grafikte en kötü 12'si" : "")
    : "Eşiğin altında ürün yok";
  cubukGrafik(sec("stok-grafik"), enKotu.map((s) => ({
    etiket: "Ürün " + s.urun_id, deger: s.esik - s.stok, vurgu: s.stok < 0,
    metin: `stok ${sayi.format(s.stok)} · eşik ${sayi.format(s.esik)}`,
  })));
}

function ciroCiz(satirlar) {
  const ozet = sec("ciro-ozet");
  if (!satirlar.length) {
    ozet.textContent = "";
    cubukGrafik(sec("ciro-grafik"), []);
    return;
  }
  let cizilecek;
  if (filtre.magaza) {
    cizilecek = satirlar.slice(0, 12).reverse().map((s) => ({
      etiket: saat.format(new Date(s.baslangic)), deger: s.net_kurus, metin: para.format(s.net_kurus / 100),
    }));
    ozet.textContent = `Mağaza ${filtre.magaza} · son ${cizilecek.length} saat`;
  } else {
    const sonSaat = satirlar[0].baslangic;
    const son = satirlar.filter((s) => s.baslangic === sonSaat).sort((a, b) => b.net_kurus - a.net_kurus);
    const toplam = son.reduce((t, s) => t + s.net_kurus, 0);
    cizilecek = son.map((s) => ({ etiket: "Mağaza " + s.magaza_id, deger: s.net_kurus, metin: para.format(s.net_kurus / 100) }));
    ozet.textContent = `${saat.format(new Date(sonSaat))} saati · ${son.length} mağaza · toplam ${para.format(toplam / 100)}`;
  }
  cubukGrafik(sec("ciro-grafik"), cizilecek);
}

async function guncelle() {
  if (istek) istek.abort();
  istek = new AbortController();
  const sorgu = new URLSearchParams({ deney: filtre.deney });
  if (filtre.magaza) sorgu.set("magaza_id", filtre.magaza);
  try {
    const yanit = await fetch("/api/pano?" + sorgu, { signal: istek.signal });
    const veri = await yanit.json();
    if (!yanit.ok) throw new Error(veri.hata);
    sonBasari = new Date();
    durum.textContent = veri.hazir ? "Son okuma " + saat.format(sonBasari) : "Bu çalıştırma için veri bekleniyor";
    durum.classList.remove("kesinti");
    tablo(stok, veri.kritik_stok.map((s) => [s.urun_id, s.stok, s.esik]),
      veri.hazir ? "Kritik stokta ürün yok." : "Stok henüz gelmedi.");
    stokCiz(veri.kritik_stok);
    ciroCiz(veri.saatlik_ciro);
    tablo(ciro, veri.saatlik_ciro.map((s) =>
      [saat.format(new Date(s.baslangic)), s.magaza_id, para.format(s.net_kurus / 100)]),
      "Bu seçim için ciro henüz gelmedi.");
    history.replaceState(null, "", "?" + sorgu);
  } catch (hata) {
    if (hata.name !== "AbortError") {
      durum.classList.add("kesinti");
      durum.textContent = hata.message + (sonBasari ? " · Son okuma " + saat.format(sonBasari) : "");
    }
  }
}

sec("filtre").addEventListener("submit", (e) => {
  e.preventDefault();
  filtre = { deney: deney.value, magaza: magaza.value };
  sonBasari = null;
  durum.classList.remove("kesinti");
  durum.textContent = "Seçim yükleniyor";
  tablo(stok, [], "Stok sorgulanıyor.");
  tablo(ciro, [], "Ciro sorgulanıyor.");
  guncelle();
});
// Açılışta kayıtlı çalıştırmaları listele; adreste kimlik yoksa en son güncellenenle başla.
async function deneyleriYukle() {
  try {
    const yanit = await fetch("/api/deneyler");
    const { deneyler } = await yanit.json();
    sec("deneyler").replaceChildren(...deneyler.map((d) => new Option(saat.format(new Date(d.son)), d.deney)));
    if (!url.searchParams.get("deney") && deneyler.length) {
      deney.value = deneyler[0].deney;
      filtre = { deney: deney.value, magaza: magaza.value };
    }
  } catch (hata) {
    // Liste alınamazsa pano yine adresteki ya da varsayılan kimlikle çalışır.
  }
}

deneyleriYukle().then(guncelle);
setInterval(guncelle, 1000);   // 5 s uyarı bütçesi: ekranda görünme = API'de görünme + en fazla 1 s
