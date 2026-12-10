"""Rapor ve sunum PDF'lerini üretir.

Rapor: dokuman/uyeler.json'daki üye, katkı ve YZ bilgileri ile `teslim` etiketinin commit'i
HTML şablonuna yerleştirilir, Microsoft Edge (ya da Chrome) başsız modda PDF'e yazdırır.
Sunum: dokuman/sunum/sunum_olustur.js PPTX'i üretir (bir kez: cd dokuman/sunum && npm install);
PowerPoint ile (yoksa LibreOffice ile) PDF'e aktarılır.

    python dokuman/pdf_olustur.py            # dokuman/teslim/ altına rapor PDF'i, sunum PPTX ve PDF'i
    python dokuman/pdf_olustur.py --tarayici "C:/Program Files/Google/Chrome/Application/chrome.exe"

Sayfa sınırı: rapor, Ekler başlığından önce en fazla 25 sayfa olmalı; aşılırsa betik hata verir.
"""
import argparse
import html
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import date
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]
DOK = KOK / "dokuman"
RAPOR = DOK / "rapor"
CIKTI = DOK / "teslim"
GRUP = "G221210026"
SINIR = 25
TARAYICILAR = [
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    "/usr/bin/chromium", "/usr/bin/google-chrome", "/usr/bin/microsoft-edge",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
]
AYLAR = ["Ocak", "Şubat", "Mart", "Nisan", "Mayıs", "Haziran", "Temmuz", "Ağustos", "Eylül", "Ekim", "Kasım", "Aralık"]


def doldur(metin):
    return '<span class="doldur">DOLDURUN</span>' if not metin else html.escape(metin)


def commit_bilgisi():
    def git(*arg):
        r = subprocess.run(["git", *arg], cwd=KOK, capture_output=True, text=True)
        return r.stdout.strip() if r.returncode == 0 else ""
    etiket = git("rev-parse", "teslim^{commit}")
    if etiket:
        return f"{etiket}"
    bas = git("rev-parse", "HEAD")
    return (f'<span class="doldur">teslim etiketi yok</span> (şimdiki HEAD: {bas[:12]})')


def degerler():
    u = json.loads((DOK / "uyeler.json").read_text(encoding="utf-8"))
    uyeler = "\n".join(
        f"<tr><td>{i}</td><td>{doldur(m['ad'])}</td><td>{doldur(m['numara'])}</td></tr>"
        for i, m in enumerate(u["uyeler"], 1))
    katki = "\n".join(
        f"<tr><td>{doldur(m['ad'])}<br><span>{doldur(m['numara'])}</span></td>"
        f"<td>{html.escape(m['sorumluluk'])}</td><td>{doldur(m['onay'])}</td></tr>"
        for m in u["uyeler"])
    yz = "\n".join(
        f"<tr><td>{html.escape(y['arac'])}</td><td>{html.escape(y['adim'])}</td><td>{html.escape(y['kapsam'])}</td></tr>"
        for y in u["yz_beyani"])
    uye_satir = " · ".join(
        f"{doldur(m['ad'])} ({doldur(m['numara'])})" for m in u["uyeler"])
    bugun = date.today()
    return {
        "{{SUBE}}": doldur(u.get("sube")),
        "{{DEPO}}": doldur(u.get("depo")),
        "{{COMMIT}}": commit_bilgisi(),
        "{{TARIH}}": f"{bugun.day} {AYLAR[bugun.month - 1]} {bugun.year}",
        "{{UYELER}}": uyeler,
        "{{UYE_SATIRI}}": uye_satir,
        "{{KATKI}}": katki,
        "{{YZ_BEYANI}}": yz,
        "{{OMURGA}}": (RAPOR / "omurga.svg").read_text(encoding="utf-8"),
    }


def tarayici_bul(secilen):
    for aday in [secilen, os.environ.get("TARAYICI"), *TARAYICILAR]:
        if aday and Path(aday).exists():
            return aday
    for ad in ("msedge", "chromium", "google-chrome", "chrome"):
        if shutil.which(ad):
            return shutil.which(ad)
    sys.exit("Edge ya da Chrome bulunamadı; --tarayici ile yol verin.")


def yazdir(tarayici, kaynak, hedef, profil):
    hedef.parent.mkdir(parents=True, exist_ok=True)
    if hedef.exists():
        hedef.unlink()
    subprocess.run([
        tarayici, "--headless=new", "--disable-gpu", "--no-first-run", "--no-pdf-header-footer",
        f"--user-data-dir={profil}", "--virtual-time-budget=5000",
        f"--print-to-pdf={hedef}", kaynak.as_uri(),
    ], check=True, capture_output=True, timeout=180)
    if not hedef.exists():
        sys.exit(f"PDF üretilemedi: {hedef}")


def uret(tarayici, sablon, hedef, deger, profil):
    metin = sablon.read_text(encoding="utf-8")
    for anahtar, karsilik in deger.items():
        metin = metin.replace(anahtar, karsilik)
    if "{{" in metin:
        sys.exit(f"Bilinmeyen yer tutucu: {metin[metin.index('{{'):metin.index('{{') + 30]}")
    # Göreli resim yolları çalışsın diye geçici dosya şablonun yanına yazılır.
    gecici = sablon.with_name(f".{sablon.stem}-dolu.html")
    gecici.write_text(metin, encoding="utf-8")
    try:
        yazdir(tarayici, gecici, hedef, profil)
    finally:
        gecici.unlink(missing_ok=True)


def sunum_uret(hedef):
    """PPTX'i üretir ve PDF'e aktarır; PDF SABIS'e, PPTX sunum için."""
    if not (DOK / "sunum" / "node_modules").exists():
        sys.exit("Sunum bağımlılıkları yok: cd dokuman/sunum && npm install")
    subprocess.run(["node", str(DOK / "sunum" / "sunum_olustur.js")], cwd=KOK, check=True)
    pptx = hedef.with_suffix(".pptx")
    if os.name == "nt":
        subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                        str(DOK / "sunum" / "pdf_aktar.ps1"), str(pptx), str(hedef)], check=True)
    else:
        subprocess.run(["soffice", "--headless", "--convert-to", "pdf", "--outdir", str(hedef.parent), str(pptx)], check=True)
    if not hedef.exists():
        sys.exit(f"Sunum PDF'i üretilemedi: {hedef}")


def sayfalar(pdf):
    metin = subprocess.run(["pdftotext", "-enc", "UTF-8", "-layout", str(pdf), "-"],
                           capture_output=True, check=True).stdout.decode("utf-8")
    return metin.split("\f")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--tarayici")
    a = ap.parse_args()
    tarayici = tarayici_bul(a.tarayici)
    deger = degerler()
    rapor = CIKTI / f"BSM461_Proje_1_{GRUP}.pdf"
    sunum = CIKTI / f"BSM461_Proje_1_{GRUP}_sunum.pdf"
    with tempfile.TemporaryDirectory() as profil:
        uret(tarayici, RAPOR / "rapor.html", rapor, deger, profil)
    sunum_uret(sunum)
    print(f"Yazıldı: {rapor.relative_to(KOK)}\nYazıldı: {sunum.with_suffix('.pptx').relative_to(KOK)}\nYazıldı: {sunum.relative_to(KOK)}")
    if not shutil.which("pdftotext"):
        print("pdftotext yok; sayfa sınırı denetlenmedi.")
        return
    s = [x for x in sayfalar(rapor) if x.strip()]
    ek = next((i for i, x in enumerate(s) if "Ek A. Ortam" in x), len(s))
    print(f"Rapor: {len(s)} sayfa, Eklerden önce {ek} sayfa (sınır {SINIR}).")
    eksik = sum(x.count("DOLDURUN") for x in s) + sum(x.count("teslim etiketi yok") for x in s)
    if eksik:
        print(f"UYARI: raporda {eksik} doldurulmamış alan var (uyeler.json / teslim etiketi).")
    if ek > SINIR:
        sys.exit(f"Rapor Eklerden önce {ek} sayfa; sınır {SINIR}.")
    print(f"Sunum: {len([x for x in sayfalar(sunum) if x.strip()])} slayt.")


if __name__ == "__main__":
    main()
