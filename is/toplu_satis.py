import argparse
from contextlib import redirect_stdout
import csv
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from olcum import yaz
from satis_ortak import (
    ALANLAR, BOYUT, DELTA, ESIK, HAM, KARANTINA, PARQUET, ROOT,
    olaylari_coz, spark_oturumu, urun_esikleri,
)


def boyutlari_oku(spark, kok=BOYUT):
    csv = spark.read.option("header", True)
    urun = csv.schema("urun_id INT, kategori STRING, marka STRING, birim_maliyet DECIMAL(12,2)").csv(kok + "urunler.csv")
    magaza = csv.schema("magaza_id INT, sehir STRING, metrekare INT").csv(kok + "magazalar.csv")
    return urun, magaza


def sorular(olay, urun, magaza, strateji=None):
    satis = olay.filter(F.col("tur") == "satis")
    hareket = olay.filter(F.col("tur").isin("satis", "iade"))
    if strateji:
        satis, hareket = satis.hint(strateji), hareket.hint(strateji)
        urun, magaza = urun.hint(strateji), magaza.hint(strateji)
    ilk10 = (satis.join(urun, "urun_id")
             .groupBy("urun_id", "kategori", "marka").agg(F.sum("adet").alias("satis_adedi"))
             .orderBy(F.desc("satis_adedi"), "urun_id").limit(10))
    oran = (hareket.join(magaza, "magaza_id").groupBy("magaza_id", "sehir")
            .agg(F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
                 F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"))
            .withColumn("iade_orani", F.when(F.col("satis_adedi") > 0, F.col("iade_adedi") / F.col("satis_adedi")))
            .orderBy(F.desc_nulls_last("iade_orani"), "magaza_id"))
    return ilk10, oran


def dosya_istatistigi(spark, yol):
    jvm = spark.sparkContext._jvm
    konum = jvm.org.apache.hadoop.fs.Path(yol)
    fs = konum.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    dosyalar = fs.listFiles(konum, True)
    boyutlar = []
    while dosyalar.hasNext():
        dosya = dosyalar.next()
        if dosya.getPath().getName().endswith((".parquet", ".json", ".jsonl")):
            boyutlar.append(dosya.getLen())
    return len(boyutlar), sum(boyutlar)


def csv_yaz(yol, cerceve, satirlar):
    yol.parent.mkdir(parents=True, exist_ok=True)
    with yol.open("w", encoding="utf-8", newline="") as dosya:
        cikti = csv.writer(dosya)
        cikti.writerow(cerceve.columns)
        cikti.writerows(satirlar)


def sure_olc(sorgu_uret, dosya, deney, kosul, tekrar=3):
    sureler = []
    for sira in range(1, tekrar + 1):
        baslangic = perf_counter()
        sonuc = sorgu_uret().collect()
        sure = perf_counter() - baslangic
        sureler.append(sure)
        yaz(dosya, deney, "sorgu_suresi", round(sure, 4), "s", kosul, sira)
    yaz(dosya, deney, "ortalama_sure", round(sum(sureler) / len(sureler), 4), "s", kosul, len(sureler))
    return sonuc


def ortak_sorgu(veri, ilk_tarih, son_tarih):
    return (veri.filter(F.col("tarih").between(ilk_tarih, son_tarih) & (F.col("tur") == "satis"))
            .groupBy("magaza_id").agg(F.sum("adet").alias("satis_adedi")).orderBy("magaza_id"))


def bicim_deneyi(spark, temiz, ad, metrik, ilk_tarih, son_tarih, klasor):
    deney_koku = f"s3a://islenmis/satis-bicim-deneyi/{ad}/"
    veri = temiz.repartition("tarih")
    referans = None
    for etiket, bicim in (("json", "json"), ("snappy", "parquet"), ("zstd", "parquet"), ("gzip", "parquet")):
        yol = deney_koku + etiket
        yazici = veri.write.mode("overwrite").partitionBy("tarih")
        if bicim == "parquet":
            yazici = yazici.option("compression", etiket)
        yazici.format(bicim).save(yol)
        adet, boyut = dosya_istatistigi(spark, yol)
        kosul = f"{ad}, {etiket}, temize alınmış aynı kayıtlar, {ilk_tarih}–{son_tarih}"
        yaz(metrik, "Z2", "dosya_adedi", adet, "dosya", kosul)
        yaz(metrik, "Z2", "dosya_boyutu", boyut, "bayt", kosul)
        def sorgu_uret():
            okuyucu = spark.read
            if bicim == "json":
                # Tarih sütunu bölüm dizininden okunur.
                okuyucu = okuyucu.schema(temiz.select(*ALANLAR).schema)
            return ortak_sorgu(okuyucu.format(bicim).load(yol), ilk_tarih, son_tarih)

        sonuc = sure_olc(sorgu_uret, metrik, "Z2", kosul)
        if referans is None:
            referans = sonuc
        elif sonuc != referans:
            raise AssertionError(f"Eşdeğer biçim sorgusu farklı çıktı verdi: {etiket}")
        if etiket == "snappy":
            with (klasor / "explain-parquet.txt").open("w", encoding="utf-8") as dosya, redirect_stdout(dosya):
                sorgu_uret().explain(mode="formatted")


def calistir(spark, a):
    kanit = a.kanit
    kanit.mkdir(parents=True, exist_ok=True)
    metrik = kanit / "olcumler.csv"
    veri_kosulu = f"{a.deney}, kaynak={a.ham}"
    ham = spark.read.text(a.ham).select(F.col("value").alias("payload"))
    sayimlar = (olaylari_coz(ham).persist(StorageLevel.DISK_ONLY))
    try:
        dagilim = sayimlar.groupBy("kusur").count().collect()
        toplam = sum(s["count"] for s in dagilim)
        for s in dagilim:
            yaz(metrik, "Z10", s.kusur or "gecerli_ham", s["count"], "olay", veri_kosulu)
        gecerli = sum(s["count"] for s in dagilim if s.kusur is None)
        if not gecerli:
            raise RuntimeError("Geçerli satış olayı bulunamadı.")
        sayimlar.filter(F.col("kusur").isNotNull()).select("payload", "kusur").write.mode("overwrite").parquet(a.karantina)
        # Üretici tekrarları aynı JSON'dur. Farklı içerikle gelen aynı id'yi sessizce seçme.
        benzersiz = sayimlar.filter(F.col("kusur").isNull()).select(*ALANLAR, "tarih").dropDuplicates()
        temiz = benzersiz.persist(StorageLevel.DISK_ONLY)
        try:
            n = temiz.count()
            if temiz.groupBy("siparis_id").count().filter("count > 1").limit(1).count():
                raise ValueError("Ham toplu veride aynı siparis_id için farklı geçerli kayıt var. Tek üretim kullanın.")
            yaz(metrik, "Z10", "tam_tekrar", gecerli - n, "olay", veri_kosulu)
            yaz(metrik, "Z1", "ham_satir", toplam, "olay", veri_kosulu)
            _, ham_bayt = dosya_istatistigi(spark, a.ham)
            yaz(metrik, "Z1", "ham_boyut", ham_bayt, "bayt", veri_kosulu)
            yaz(metrik, "Z1", "satir_boyutu_ortalama", round(ham_bayt / toplam, 4), "bayt/olay", veri_kosulu)

            aralik = temiz.agg(F.min("tarih").alias("ilk"), F.max("tarih").alias("son")).first()
            ilk_tarih = a.ilk_tarih or aralik.ilk
            son_tarih = a.son_tarih or aralik.son
            if str(ilk_tarih) > str(son_tarih):
                raise ValueError("İlk tarih son tarihten sonra olamaz.")
            veri = temiz.repartition("tarih")
            (veri.write.mode("overwrite").option("compression", a.kodek)
             .partitionBy("tarih").parquet(a.parquet))
            adet, boyut = dosya_istatistigi(spark, a.parquet)
            yaz(metrik, "Z4", "parquet_dosyasi", adet, "dosya", veri_kosulu)
            yaz(metrik, "Z4", "parquet_dosya_ortalamasi", round(boyut / adet, 2), "bayt", veri_kosulu)
            (veri.filter(F.col("tarih") < aralik.son).write.format("delta").mode("overwrite")
             .partitionBy("tarih").save(a.delta))
            (veri.filter(F.col("tarih") == aralik.son).write.format("delta").mode("append")
             .partitionBy("tarih").save(a.delta))
            urun_esikleri(temiz).write.mode("overwrite").parquet(a.esik)
            if a.kiyasla:
                bicim_deneyi(spark, temiz, a.deney, metrik, ilk_tarih, son_tarih, kanit)
        finally:
            temiz.unpersist()
    finally:
        sayimlar.unpersist()

    from delta.tables import DeltaTable

    gecmis = DeltaTable.forPath(spark, a.delta).history()
    son_surmler = [r.version for r in gecmis.select("version").orderBy(F.desc("version")).take(2)]
    with (kanit / "delta-gecmis.txt").open("w", encoding="utf-8") as dosya, redirect_stdout(dosya):
        gecmis.select("version", "timestamp", "operation").show(10, truncate=False)
        for surum in son_surmler:
            eski_olay = spark.read.format("delta").option("versionAsOf", surum).load(a.delta)
            print(f"Sürüm {surum}: {eski_olay.count()} satır")

    urun, magaza = boyutlari_oku(spark, a.boyut)
    secim = spark.read.format("delta").load(a.delta).filter(F.col("tarih").between(ilk_tarih, son_tarih))
    with (kanit / "explain-1.txt").open("w", encoding="utf-8") as dosya, redirect_stdout(dosya):
        for sorgu in sorular(secim, urun, magaza, "BROADCAST"):
            sorgu.explain(mode="formatted")
    ilk10, oran = sorular(secim, urun, magaza, "BROADCAST")
    csv_yaz(kanit / "ilk10-urun.csv", ilk10, ilk10.collect())
    csv_yaz(kanit / "magaza-iade.csv", oran, oran.collect())

    if a.kiyasla:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        for soru in range(2):
            birlesimler = {}
            for strateji in ("MERGE", "BROADCAST"):
                def sorgu_uret():
                    return sorular(secim, urun, magaza, strateji)[soru]

                with (kanit / f"explain-z5-{soru + 1}-{strateji.lower()}.txt").open("w", encoding="utf-8") as dosya, redirect_stdout(dosya):
                    sorgu_uret().explain(mode="formatted")
                birlesimler[strateji] = sure_olc(sorgu_uret, metrik, "Z5", f"{a.deney}, soru {soru + 1}, {strateji}, {n} olay")
            if birlesimler["MERGE"] != birlesimler["BROADCAST"]:
                raise AssertionError("Join stratejileri farklı sonuç verdi.")

    if a.ui_bekle:
        from time import sleep
        print(f"Spark UI {a.ui_bekle} saniye açık kalacak: {spark.sparkContext.uiWebUrl}", flush=True)
        sleep(a.ui_bekle)


def main():
    ap = argparse.ArgumentParser(description="Satış ve iade için Spark toplu işi")
    for secenek, deger in (("ham", HAM), ("boyut", BOYUT), ("parquet", PARQUET), ("delta", DELTA),
                           ("esik", ESIK), ("karantina", KARANTINA)):
        ap.add_argument("--" + secenek, default=deger)
    from datetime import date
    from pathlib import Path

    ap.add_argument("--ilk-tarih", type=date.fromisoformat)
    ap.add_argument("--son-tarih", type=date.fromisoformat)
    ap.add_argument("--kanit", type=Path, default=ROOT / "kanit")
    ap.add_argument("--deney", default="toplu")
    ap.add_argument("--kodek", choices=("snappy", "zstd", "gzip"), default="gzip")
    ap.add_argument("--ui-bekle", type=int, default=0, metavar="SANİYE")
    ap.add_argument("--kiyasla", action="store_true")
    a = ap.parse_args()
    spark = spark_oturumu("satis-toplu")
    try:
        calistir(spark, a)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
