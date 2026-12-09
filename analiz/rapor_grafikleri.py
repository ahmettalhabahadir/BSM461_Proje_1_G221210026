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
    with open(KANIT / "akis" / "gecikme-wm12g.csv", encoding="utf-8", newline="") as f:
        dagilim = {int(r["gecikme_dakika_alt"]): int(r["olay"]) for r in csv.DictReader(f)}
    ozet = {d: json.loads((KANIT / "akis" / f"ozet-{d}.json").read_text(encoding="utf-8")) for d in ("wm12g", "wm32")}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.2), layout="constrained", width_ratios=(1.7, 1))
    dakika = [d for d in sorted(dagilim) if d >= 1]
    a1.bar(dakika, [dagilim[d] for d in dakika], .8, align="edge",
           color=[VURGU if d >= 12 else ACIK for d in dakika])
    for sinir, ad in ((12, "watermark 12 dk"), (32, "watermark 32 dk")):
        a1.axvline(sinir, color="black", lw=1, ls="--")
        a1.text(sinir - .3, max(dagilim[d] for d in dakika) * 1.02, ad, ha="right", fontsize=9)
    a1.set_xlim(0, 34)
    gec = sum(dagilim[d] for d in dakika)
    gec12 = sum(dagilim[d] for d in dakika if d >= 12)
    eksen(a1, f"Geç olayların gecikmesi ({sayi(gec)} olay ≥ 1 dk; {sayi(gec12)} olay ≥ 12 dk)",
          "Gecikme (Kafka zamanı − olay zamanı), dakika", "Olay")
    for d in ("gec30w12-g", "gec30-g"):
        ozet[d] = json.loads((KANIT / "akis" / f"ozet-{d}.json").read_text(encoding="utf-8"))
    for j, (_, (d12, d32)) in enumerate((("%1 geç (kart)", ("wm12g", "wm32")),
                                             ("%30 geç", ("gec30w12-g", "gec30-g")))):
        for i, (d, renk) in enumerate(((d12, VURGU), (d32, KOYU))):
            k = ozet[d]["watermark_kayip_yuzde"]
            x = j + (i - .5) * .36
            a2.bar(x, k, .36, color=renk, label=("watermark 12 dk", "watermark 32 dk")[i] if j == 0 else None)
            a2.text(x, k + .3, f"%{k:.2f}".replace(".", ",") + f"\n{sayi(ozet[d]['watermark_nedeniyle_sayilmayan_olay'])}",
                    ha="center", va="bottom", fontsize=8.5)
    a2.axhline(0.1, color="black", lw=1, ls="--")
    a2.text(.5, .6, "kart sınırı %0,1", ha="center", fontsize=8.5)
    a2.set_xticks([0, 1], ["%1 geç (kart)", "%30 geç"])
    a2.set_ylim(0, 23)
    a2.legend(frameon=False, fontsize=8.5, loc="upper left")
    eksen(a2, "Ciroda sayılmayan olay (≤ 30 dk gecikme)", "", "%")
    fig.suptitle("Aynı yük ve süre (200 olay/s, 180 s); solda kart koşulundaki geç olayların gecikmesi")
    kaydet(fig, "grafik-watermark.png")


def yigin_sureleri(deney, sorgu="satis-stok"):
    sureler = []
    for satir in (KANIT / "ciktilar" / f"akis-{deney}.jsonl").read_text(encoding="utf-8").splitlines():
        r = json.loads(satir)
        if r.get("name") == sorgu and r.get("numInputRows", 0) > 0:
            sureler.append(r["durationMs"]["triggerExecution"] / 1000)
    return sorted(sureler)


def uyari():
    kosular = (("wm32", "200 olay/s"), ("tepe-g", "1.800 olay/s\n1. koşu"), ("uctan3-g", "1.800 olay/s\ntekrar"),
               ("stres-g", "7.200 olay/s"))
    fig, (a1, a2, a3) = plt.subplots(1, 3, figsize=(13, 4.3), layout="constrained", width_ratios=(1.7, 1, 1))
    for i, (deney, ad) in enumerate(kosular):
        o = json.loads((KANIT / "akis" / f"ozet-{deney}.json").read_text(encoding="utf-8"))
        degerler = [o[f"stok_uyari_gecikme_ust_{k}_ms"] / 1000 for k in ("ortanca", "p95", "en_cok")]
        for j, (d, renk) in enumerate(zip(degerler, (ACIK, KOYU, GRI))):
            a1.bar(i + (j - 1) * .26, d, .26, color=renk, label=("ortanca", "p95", "en çok")[j] if i == 0 else None)
            a1.text(i + (j - 1) * .26, d, f"{d:.1f}".replace(".", ","), ha="center", va="bottom", fontsize=8)
    a1.axhline(5, color=VURGU, lw=1.2, ls="--")
    a1.text(3.45, 5.15, "kart: 5 s", ha="right", color=VURGU, fontsize=9)
    a1.set_xticks(range(len(kosular)), [k[1] for k in kosular])
    eksen(a1, "Stok yığını üst sınırı: Kafka → MongoDB", "", "Saniye")
    a1.legend(frameon=False, loc="upper left")
    u = json.loads((KANIT / "akis" / "uctan-uca-uctan3-g.json").read_text(encoding="utf-8"))
    for i, (tur, renk) in enumerate((("stok", KOYU), ("ciro", ACIK))):
        sure = [r["sure_s"] for r in u["olcumler"] if r["tur"] == tur]
        a2.scatter([i + (k % 5 - 2) * .06 for k in range(len(sure))], sure, color=renk, s=22, zorder=3)
        a2.text(i, max(sure) + .15, f"en çok {max(sure):.2f} s".replace(".", ","), ha="center", fontsize=8.5)
    a2.axhline(5, color=VURGU, lw=1.2, ls="--")
    a2.axhline(4, color=VURGU, lw=.8, ls=":")
    a2.text(1.45, 4.05, "5 s − 1 s pano yenilemesi", ha="right", color=VURGU, fontsize=8)
    a2.set_xticks([0, 1], ["stok uyarısı", "ciro"])
    a2.set_xlim(-.5, 1.5)
    a2.set_ylim(0, 6)
    eksen(a2, f"Uçtan uca, 1.800 olay/s ({len(u['olcumler']) // 2}+{len(u['olcumler']) // 2} deneme)",
          "Kafka'ya yazıldı → pano API'sinde göründü", "Saniye")
    s3, yerel = yigin_sureleri("deneme2"), yigin_sureleri("deneme3")
    a3.bar(["S3 (s3a://)", "yerel disk"], [s3[len(s3) // 2], yerel[len(yerel) // 2]], color=[VURGU, KOYU], width=.55)
    for i, x in enumerate((s3, yerel)):
        a3.text(i, x[len(x) // 2], f"ortanca {x[len(x) // 2]:.2f} s\nen çok {x[-1]:.2f} s".replace(".", ","),
                ha="center", va="bottom", fontsize=8.5)
    a3.set_ylim(0, s3[len(s3) // 2] * 1.35)
    eksen(a3, "Durum checkpoint'i nerede?", "stok yığını, 50 olay/s, 1 s tetik", "Saniye")
    kaydet(fig, "grafik-uyari.png")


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
    satirlar = olcumler(KANIT / "toplu" / "olcumler.csv")
    etiket = ("json", "snappy", "zstd", "gzip")
    boyut = {r["kosul"].split(", ")[1]: float(r["deger"]) / 1e6 for r in satirlar
             if r["deney"] == "Z2" and r["olcut"] == "dosya_boyutu"}
    sure = {r["kosul"].split(", ")[1]: float(r["deger"]) for r in satirlar
            if r["deney"] == "Z2" and r["olcut"] == "ortalama_sure"}
    deger = {r["olcut"]: float(r["deger"]) for r in satirlar if r["deney"] == "Z10"}
    temiz = deger["gecerli_ham"] - deger["tam_tekrar"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4), layout="constrained")
    renk = [VURGU, ACIK, ACIK, KOYU]
    a1.bar(etiket, [boyut[e] for e in etiket], color=renk)
    for i, e in enumerate(etiket):
        a1.text(i, boyut[e], f"{boyut[e]:.1f}".replace(".", ","), ha="center", va="bottom")
    eksen(a1, f"Toplam dosya boyutu ({sayi(temiz)} olay)", "", "MB")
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
    uyari()
    kafka_bolum()
    bicim_ve_join()
    print("grafikler:", ", ".join(sorted(p.name for p in CIKTI.glob("*.png"))))


if __name__ == "__main__":
    main()
