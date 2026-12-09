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
guncelle();
setInterval(guncelle, 1000);   // 5 s uyarı bütçesi: ekranda görünme = API'de görünme + en fazla 1 s
