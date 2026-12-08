"""Rapor ve sunum için ölçüm grafikleri (kanit/ altındaki ölçüm dosyalarından).

docker compose exec -T araclar python analiz/rapor_grafikleri.py
Çıktı: kanit/grafikler/*.png
"""
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt

KANIT = Path("kanit")
CIKTI = KANIT / "grafikler"
KOYU, ACIK, VURGU, GRI = "#186754", "#8cc5b0", "#c2562f", "#9aa5a1"


def eksen(ax, baslik, x="", y=""):
    ax.set(title=baslik, xlabel=x, ylabel=y, axisbelow=True)
    ax.grid(axis="y", color="#dce6e2")
    ax.spines[["top", "right"]].set_visible(False)


def kaydet(fig, ad):
    fig.savefig(CIKTI / ad, dpi=160)
    plt.close(fig)


def sayi(x):
    return f"{x:,.0f}".replace(",", ".")


def watermark():
    fig, eksenler = plt.subplots(1, 2, figsize=(11, 4.2), layout="constrained", sharey=True)
    for ax, (deney, etiket) in zip(eksenler, (("wm12", "Watermark 12 dk"), ("wm130", "Watermark 130 dk"))):
        ozet = json.loads((KANIT / "akis-docker" / f"ozet-{deney}.json").read_text(encoding="utf-8"))
        pencereler = ozet["saatlik_pencereler"]
        saat = [p["pencere_utc"][11:16] + " UTC" for p in pencereler]
        x = range(len(saat))
        ax.bar([i - .2 for i in x], [p["kabul_edilen_olay"] for p in pencereler], .4, color=GRI, label="Kabul edilen olay")
        ax.bar([i + .2 for i in x], [p["ciroda_sayilan"] for p in pencereler], .4, color=KOYU, label="Ciroda sayılan")
        for i, p in enumerate(pencereler):
            ax.text(i + .2, p["ciroda_sayilan"], sayi(p["ciroda_sayilan"]), ha="center", va="bottom", fontsize=9)
        ax.set_xticks(list(x), saat)
        kayip = ozet["watermark_kayip_yuzde"]
        eksen(ax, f"{etiket} · kayıp %{kayip:.2f}".replace(".", ","), "Saatlik pencere başlangıcı", "Olay")
    eksenler[0].legend(frameon=False)
    fig.suptitle("Aynı yük (%30 geç, en fazla 120 dk): pencere başına sayılan olay")
    kaydet(fig, "grafik-watermark.png")


def kafka_bolum():
    veri = json.loads((KANIT / "kafka-bolum-olcumu.json").read_text(encoding="utf-8"))["dagilim"]
    fig, ax = plt.subplots(figsize=(11, 4.2), layout="constrained")
    renk = {"urun": VURGU, "magaza": ACIK, "magaza-urun": KOYU}
    ad = {"urun": "urun_id", "magaza": "magaza_id", "magaza-urun": "magaza_id:urun_id"}
    for j, (anahtar, d) in enumerate(veri.items()):
        sayilar = d["bolum_basina_onaylanan"]
        ax.bar([i + (j - 1) * .27 for i in range(8)], sayilar, .27, color=renk[anahtar],
               label=f"{ad[anahtar]} · en dolu/ortalama {d['en_dolu_bolum_bolu_ortalama']:.2f}".replace(".", ","))
    ax.axhline(10000 / 8, color="black", lw=.8, ls="--")
    ax.text(7.45, 10000 / 8 + 40, "ortalama 1.250", ha="right", fontsize=9)
    ax.set_xticks(range(8), [f"bölüm {i}" for i in range(8)])
    eksen(ax, "Aynı 10.000 olay, 8 bölümlü Kafka konusu: anahtara göre bölüm doluluğu", "", "Olay")
    ax.legend(frameon=False)
    kaydet(fig, "grafik-kafka-bolum.png")


def olcumler(yol):
    with open(yol, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def bicim_ve_join():
    satirlar = olcumler(KANIT / "rapor-docker" / "olcumler.csv")
    etiket = ("json", "snappy", "zstd", "gzip")
    boyut = {r["kosul"].split(", ")[1]: float(r["deger"]) / 1e6 for r in satirlar
             if r["deney"] == "Z2" and r["olcut"] == "dosya_boyutu"}
    sure = {r["kosul"].split(", ")[1]: float(r["deger"]) for r in satirlar
            if r["deney"] == "Z2" and r["olcut"] == "ortalama_sure"}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4), layout="constrained")
    renk = [VURGU, ACIK, ACIK, KOYU]
    a1.bar(etiket, [boyut[e] for e in etiket], color=renk)
    for i, e in enumerate(etiket):
        a1.text(i, boyut[e], f"{boyut[e]:.1f}".replace(".", ","), ha="center", va="bottom")
    eksen(a1, "Toplam dosya boyutu (2.988.087 olay)", "", "MB")
    a2.bar(etiket, [sure[e] for e in etiket], color=renk)
    for i, e in enumerate(etiket):
        a2.text(i, sure[e], f"{sure[e]:.3f}".replace(".", ","), ha="center", va="bottom")
    eksen(a2, "Aynı sorgu, 3 tekrar ortalaması", "", "Saniye")
    kaydet(fig, "grafik-bicim.png")

    ort = {(r["kosul"].split(", ")[1], r["kosul"].split(", ")[2]): float(r["deger"]) for r in satirlar
           if r["deney"] == "Z5" and r["olcut"] == "ortalama_sure"}
    fig, ax = plt.subplots(figsize=(8, 3.8), layout="constrained")
    for j, (strateji, renk) in enumerate((("MERGE", GRI), ("BROADCAST", KOYU))):
        degerler = [ort[(f"soru {s}", strateji)] for s in (1, 2)]
        ax.bar([s + (j - .5) * .35 for s in (0, 1)], degerler, .35, color=renk,
               label="sort-merge join" if strateji == "MERGE" else "broadcast join")
        for s, d in enumerate(degerler):
            ax.text(s + (j - .5) * .35, d, f"{d:.3f}".replace(".", ","), ha="center", va="bottom")
    ax.set_xticks([0, 1], ["Soru 1 · ilk 10 ürün", "Soru 2 · mağaza iade oranı"])
    eksen(ax, "Join stratejisi: 3 tekrar ortalaması (AQE kapalı)", "", "Saniye")
    ax.legend(frameon=False)
    kaydet(fig, "grafik-join.png")


def main():
    CIKTI.mkdir(parents=True, exist_ok=True)
    watermark()
    kafka_bolum()
    bicim_ve_join()
    print("grafikler:", ", ".join(sorted(p.name for p in CIKTI.glob("*.png"))))


if __name__ == "__main__":
    main()
