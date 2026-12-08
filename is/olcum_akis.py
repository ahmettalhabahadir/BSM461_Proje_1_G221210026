import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import quantiles
from time import perf_counter_ns

from pyspark.sql import functions as F

from olcum import yaz
from pano.depo import baglan, ciro_oku, koleksiyonlar, stok_oku
from satis_ortak import (
    BASLANGIC_STOK, ROOT, akis_yollari, calisma_kimligi, hareketler, olaylari_coz, saatlik_ciro, spark_oturumu,
)


def uretim_sonucu(yol):
    if yol is None:
        return {}
    satirlar = yol.read_text(encoding="utf-8-sig").splitlines()
    ozet = [satir.removeprefix("URETIM ") for satir in satirlar if satir.startswith("URETIM ")]
    if not ozet:
        raise ValueError(f"Üretici özeti bulunamadı: {yol}")
    return json.loads(ozet[-1])


def servis_p99_ms(sorgu):
    for _ in range(10):
        sorgu()
    sureler = []
    for _ in range(200):
        baslangic = perf_counter_ns()
        sorgu()
        sureler.append((perf_counter_ns() - baslangic) / 1e6)
    return round(quantiles(sureler, n=100, method="inclusive")[98], 4)


def ilerlemeyi_oku(yol):
    kayitlar = []
    okunamayan = 0
    if yol and yol.exists():
        for satir in yol.read_text(encoding="utf-8").splitlines():
            if not satir:
                continue
            try:
                kayit = json.loads(satir)
                if isinstance(kayit, dict):
                    kayitlar.append(kayit)
                else:
                    okunamayan += 1
            except json.JSONDecodeError:
                okunamayan += 1
    return kayitlar, okunamayan


def _ms(zaman):
    return datetime.fromisoformat(zaman.replace("Z", "+00:00")).timestamp() * 1000


def uyari_gecikmeleri(ilerlemeler, sorgu, tanim):
    """Bir olayın MongoDB'de görünmesine kadar geçen sürenin üst sınırı, yığın başına.

    Yığın k'nın ofsetleri yığın k-1 başladıktan sonra sabitlenir; o arada Kafka'ya yazılan en eski olay
    en geç yığın k'nın MongoDB yazması bittiğinde görünür. Üst sınır = yazma bitişi - yığın k-1 başlangıcı.
    """
    baslangic = {}
    for adim in ilerlemeler:
        if adim.get("name") == sorgu and "timestamp" in adim:
            baslangic[adim["batchId"]] = min(baslangic.get(adim["batchId"], 1e18), _ms(adim["timestamp"]))
    sureler = []
    for kayit in ilerlemeler:
        if kayit.get("tanim") != tanim or "yazildi_ms" not in kayit:
            continue
        onceki = baslangic.get(kayit["batchId"] - 1, baslangic.get(kayit["batchId"]))
        if onceki is not None:
            sureler.append(kayit["yazildi_ms"] - onceki)
    if not sureler:
        return {}
    sureler.sort()
    return {"en_cok": round(sureler[-1]), "p95": round(sureler[min(len(sureler) - 1, int(0.95 * len(sureler)))]),
            "ortanca": round(sureler[len(sureler) // 2]), "yigin": len(sureler)}


def sonuc_ozeti(spark, a, stok, ciro):
    yol = akis_yollari(a.deney, a.depo)
    ham = spark.read.format("delta").load(yol["ham"])
    kabul = spark.read.format("delta").load(yol["olay"])
    n_kabul = kabul.count()
    n_ham = ham.count()
    kusurlar = Counter()
    for row in olaylari_coz(ham).groupBy("kusur").count().collect():
        if row.kusur is not None:
            kusurlar[row.kusur] = row["count"]
    bolum_sayilari = {r.bolum: r["count"] for r in ham.groupBy("bolum").count().collect()}
    if not n_ham or not n_kabul or not bolum_sayilari:
        raise RuntimeError("Akıştan sonuç çıkmadı. Üretici ve Spark ilerleme günlüğünü kontrol edin.")
    if max(bolum_sayilari) >= a.bolum:
        raise ValueError("Ölçümdeki --bolum ile Kafka konusu uyuşmuyor.")
    dagilim = [bolum_sayilari.get(bolum, 0) for bolum in range(a.bolum)]
    gecerli = n_ham - sum(kusurlar.values())
    # Stok hareketleri de 0 kuruşla saatlik olay sayısına dahil edilir.
    panodaki_pencereler = list(ciro.find({"deney": a.deney}))
    ciro_sayimi = sum(s["olay_sayisi"] for s in panodaki_pencereler)
    ilerlemeler, okunamayan = ilerlemeyi_oku(a.ilerleme)
    atilan_toplam, okunan_toplam = {}, {}
    for adim in ilerlemeler:
        if adim.get("name") != "satis-ciro":
            continue
        anahtar = (adim["id"], adim["batchId"])
        # Operatör başına: tekilleştirme (olay düzeyi) ve pencere toplaması (kısmi toplama sonrası satır).
        atilan = tuple(d.get("numRowsDroppedByWatermark", 0) for d in adim.get("stateOperators", []))
        atilan_toplam[anahtar] = max(atilan_toplam.get(anahtar, ()), atilan)
        okunan_toplam[anahtar] = adim.get("numInputRows", 0)
    operator_atilan = [sum(x) for x in zip(*atilan_toplam.values())] if atilan_toplam else []
    watermark_atilan = sum(operator_atilan)
    ciro_okunan = sum(okunan_toplam.values())
    # Ciro akışı Kafka'daki bütün kayıtları okuduysa eksik kalan her tekil olay watermark'a takılmıştır.
    tukendi = ciro_okunan == n_ham
    watermark_kayip = n_kabul - ciro_sayimi if tukendi else None
    beklenen_pencere = {
        r.bas_epoch: r.olay for r in saatlik_ciro(kabul)
        .groupBy(F.unix_seconds("window.start").alias("bas_epoch"))
        .agg(F.sum("olay_sayisi").alias("olay")).collect()
    }
    gorulen_pencere = Counter()
    for s in panodaki_pencereler:
        gorulen_pencere[int(s["baslangic"].timestamp())] += s["olay_sayisi"]
    pencereler = [
        {"pencere_utc": datetime.fromtimestamp(bas, timezone.utc).isoformat(),
         "kabul_edilen_olay": beklenen_pencere[bas], "ciroda_sayilan": gorulen_pencere.get(bas, 0)}
        for bas in sorted(beklenen_pencere)
    ]
    stok_gecikme = uyari_gecikmeleri(ilerlemeler, "satis-stok", "stok_guncelleme")
    ciro_gecikme = uyari_gecikmeleri(ilerlemeler, "satis-ciro", "ciro_guncelleme")
    aktarim = uretim_sonucu(a.uretim)
    durum = {
        "ham_olay": n_ham,
        "gecersiz_olay": sum(kusurlar.values()),
        "gecerli_kimlik_tekrari": gecerli - n_kabul,
        "gecerli_tekil_olay": n_kabul,
        "ciroda_sayilan_olay": ciro_sayimi,
        "su_an_ciroda_eksik_yuzde": round(100 * (n_kabul - ciro_sayimi) / n_kabul, 4),
        "ciro_akisinin_okudugu_kayit": ciro_okunan,
        "spark_watermark_atilan_satir": watermark_atilan,
        "watermark_nedeniyle_sayilmayan_olay": watermark_kayip,
        "watermark_kayip_yuzde": None if watermark_kayip is None else round(100 * watermark_kayip / n_kabul, 4),
        "ilerleme_okunamayan_satir": okunamayan,
        "ciro_akisinin_okumadigi_kayit": n_ham - ciro_okunan,
        "en_dolu_bolum_bolu_ortalama": round(max(dagilim) / (n_ham / a.bolum), 4),
        "stok_uyari_gecikme_ust_en_cok_ms": stok_gecikme.get("en_cok"),
        "stok_uyari_gecikme_ust_p95_ms": stok_gecikme.get("p95"),
        "stok_uyari_gecikme_ust_ortanca_ms": stok_gecikme.get("ortanca"),
        "ciro_guncelleme_gecikme_ust_en_cok_ms": ciro_gecikme.get("en_cok"),
        "stok_veri_yigini": stok_gecikme.get("yigin"),
        "stok_sorgusu_p99_ms": servis_p99_ms(lambda: stok_oku(stok, a.deney)),
        "magaza_ciro_sorgusu_p99_ms": servis_p99_ms(lambda: ciro_oku(ciro, a.deney, a.magaza)),
    }
    if aktarim:
        durum.update({
            "uretici_onaylanan": aktarim["onaylanan"],
            "uretici_onaylanip_okunmayan": aktarim["onaylanan"] - n_ham,
            "uretici_hiz_olay_s": round(aktarim["uretilen"] / aktarim["uretim_suresi_s"], 4),
        })
    if a.dogrula:
        denetle(kabul, panodaki_pencereler, stok, a)
    kosul = json.dumps({"deney": a.deney, "magaza": a.magaza, "bolum": a.bolum, "uretim": aktarim}, ensure_ascii=False)
    for ad, deger in durum.items():
        if deger is None:
            continue
        birim = ("ms" if ad.endswith("_ms") else "%" if ad.endswith("_yuzde") else "olay/s" if ad.endswith("olay_s")
                 else "satır" if ad.endswith("_satir") else "kayıt" if ad.endswith("_kayit")
                 else "yığın" if ad.endswith("_yigini")
                 else "oran" if ad.startswith("en_dolu") else "olay")
        yaz(a.kanit / "olcumler.csv", "Z6" if ad.endswith("_p99_ms") else "Z8", ad, deger, birim, kosul,
            200 if ad.endswith("_p99_ms") else 1)
    ozet = {**durum, "watermark_atilan_operator_basina": operator_atilan,
            "kusur_nedenleri": dict(kusurlar), "kafka_bolum_sayilari": dagilim,
            "saatlik_pencereler": pencereler, "uretici": aktarim}
    ozet_yolu = a.kanit / f"ozet-{a.deney}.json"
    ozet_yolu.write_text(json.dumps(ozet, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(ozet, ensure_ascii=False, indent=2))


def denetle(kabul, panodaki_pencereler, stok, a):
    if a.referans:
        diger_stok = {s["urun_id"]: (s["stok"], s["esik"]) for s in stok.find({"deney": a.referans})}
        mevcut = {s["urun_id"]: (s["stok"], s["esik"]) for s in stok.find({"deney": a.deney})}
        if not diger_stok or mevcut != diger_stok:
            raise AssertionError(f"Stoklar kesintisiz {a.referans} koşusuyla eşleşmedi.")
    beklenen = {
        (r.magaza_id, r.bas_epoch): (r.net_kurus, r.olay_sayisi)
        for r in saatlik_ciro(kabul).select("magaza_id", "net_kurus", "olay_sayisi",
                                           F.unix_seconds("window.start").alias("bas_epoch")).collect()
    }
    gorulen = {(r["magaza_id"], int(r["baslangic"].timestamp())): (r["net_kurus"], r["olay_sayisi"])
               for r in panodaki_pencereler}
    if beklenen != gorulen:
        raise AssertionError("MongoDB ciro pencereleri Delta olaylarından hesaplanan referansla eşleşmedi.")
    # Stok: başlangıç stoğu + Delta'daki tekil olayların net hareketi, MongoDB'deki mutlak değere eşit olmalı.
    taban = (kabul.sparkSession.read.schema("urun_id INT, baslangic_stok LONG").option("header", True)
             .csv(a.baslangic_stok))
    hesap = {
        r.urun_id: r.stok for r in hareketler(kabul).groupBy("urun_id").agg(F.sum("stok_farki").alias("fark"))
        .join(taban, "urun_id").select("urun_id", (F.col("baslangic_stok") + F.col("fark")).alias("stok")).collect()
    }
    depoda = {s["urun_id"]: s["stok"] for s in stok.find({"deney": a.deney, "urun_id": {"$in": list(hesap)}})}
    if hesap != depoda:
        farkli = sorted(k for k in hesap if hesap[k] != depoda.get(k))[:5]
        raise AssertionError(f"MongoDB stokları Delta olaylarından hesaplananla eşleşmedi: ürün {farkli}")
    print(f"DENETİM: {len(gorulen)} ciro penceresi ve {len(hesap)} ürün stoku Delta'daki tekil olaylarla birebir eşleşti.",
          flush=True)


def main():
    ap = argparse.ArgumentParser(description="Akış, bölümleme ve servis deposu ölçümü")
    ap.add_argument("--deney", type=calisma_kimligi, required=True)
    ap.add_argument("--depo")
    ap.add_argument("--mongo")
    ap.add_argument("--bolum", type=int, default=8)
    ap.add_argument("--magaza", type=int, choices=range(1, 21), default=7)
    ap.add_argument("--kanit", type=Path, default=ROOT / "kanit")
    ap.add_argument("--uretim", type=Path)
    ap.add_argument("--ilerleme", type=Path)
    ap.add_argument("--baslangic-stok", default=BASLANGIC_STOK)
    ap.add_argument("--dogrula", action="store_true", help="Geç kayıp beklenmeyen deneyde ciroyu referansla doğrula")
    ap.add_argument("--referans", type=calisma_kimligi, help="Aynı olaylarla kesintisiz çalıştırma kimliği")
    a = ap.parse_args()
    if a.bolum <= 0:
        ap.error("Bölüm sayısı pozitif olmalı.")
    if a.referans and not a.dogrula:
        ap.error("--referans, --dogrula ile kullanılır.")
    a.kanit.mkdir(parents=True, exist_ok=True)
    a.ilerleme = a.ilerleme or a.kanit / "ciktilar" / f"akis-{a.deney}.jsonl"
    spark = spark_oturumu(f"satis-olcum-{a.deney}")
    try:
        with baglan(a.mongo) as baglanti:
            sonuc_ozeti(spark, a, *koleksiyonlar(baglanti))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
