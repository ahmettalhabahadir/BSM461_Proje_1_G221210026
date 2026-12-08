import csv
from pathlib import Path


ALANLAR = ("deney", "olcut", "deger", "birim", "kosul", "tekrar")


def yaz(dosya, deney, olcut, deger, birim, kosul, tekrar=1):
    if dosya is None:
        return
    yol = Path(dosya)
    yol.parent.mkdir(parents=True, exist_ok=True)
    baslik = not yol.exists() or not yol.stat().st_size
    with yol.open("a", encoding="utf-8", newline="") as cikti:
        csv_yaz = csv.writer(cikti)
        if baslik:
            csv_yaz.writerow(ALANLAR)
        csv_yaz.writerow((deney, olcut, deger, birim, kosul, tekrar))
