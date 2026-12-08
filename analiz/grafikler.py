import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import FuncFormatter


def oku(klasor, dosya):
    with (klasor / dosya).open(encoding="utf-8", newline="") as girdi:
        return list(csv.DictReader(girdi))


def ciz(etiket, deger, baslik, eksen, yol, bicim):
    fig, ax = plt.subplots(figsize=(10, max(4.5, len(etiket) * .31 + 1.6)), layout="constrained")
    ax.barh(etiket, deger, color="#186754")
    ax.invert_yaxis()
    ax.xaxis.set_major_formatter(FuncFormatter(bicim))
    ax.set(xlabel=eksen, title=baslik, axisbelow=True)
    ax.grid(axis="x", color="#dce6e2")
    ax.spines[["top", "right"]].set_visible(False)
    fig.savefig(yol, dpi=160)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description="Spark kısaltılmış sonuçlarından iki toplu analiz grafiği üretir")
    ap.add_argument("--kanit", type=Path, default=Path("kanit"))
    a = ap.parse_args()
    urunler = oku(a.kanit, "ilk10-urun.csv")
    magazalar = [r for r in oku(a.kanit, "magaza-iade.csv") if r["iade_orani"]]
    if not urunler or not magazalar:
        raise ValueError("Grafikler için toplu işten satış ve iade oranı sonucu gerekli.")
    ciz([f"{r['urun_id']} · {r['kategori']}" for r in urunler], [int(r["satis_adedi"]) for r in urunler],
        "Satış adedine göre ilk 10 ürün", "Satış adedi", a.kanit / "grafik-ilk10.png",
        lambda x, _: f"{x:,.0f}".replace(",", "."))
    ciz([f"{r['magaza_id']} · {r['sehir']}" for r in magazalar], [float(r["iade_orani"]) * 100 for r in magazalar],
        "Mağazalara göre iade oranı", "İade adedi / satış adedi (%)", a.kanit / "grafik-iade.png",
        lambda x, _: f"%{x:g}".replace(".", ","))
    urun, magaza = urunler[0], magazalar[0]
    oran = f"%{float(magaza['iade_orani']) * 100:.2f}".replace(".", ",")
    (a.kanit / "grafik-bulgulari.txt").write_text(
        f"{urun['urun_id']} numaralı ürün seçilen dönemde {urun['satis_adedi']} adetle ilk sırada.\n"
        f"{magaza['magaza_id']} numaralı mağaza seçilen dönemde {oran} ile en yüksek iade oranına sahip.\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
