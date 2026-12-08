"""Yazma sürerken sürücüyü öldürme deneyi (Adım 10, Z7).

hazirla: kaynak Delta tablosundan Delta ve çıplak Parquet taban kopyası yazar.
yaz:     aynı yollara adet × 2 ile üzerine yazmaya başlar; dışarıdan `kill -9` ile kesilir.
oku:     iki kopyayı okuyup satır sayısını ve adet toplamını yazdırır.
"""
import argparse
from pyspark.sql import functions as F

from satis_ortak import DELTA, calisma_kimligi, spark_oturumu


def ozet(spark, bicim, yol):
    try:
        satir = spark.read.format(bicim).load(yol).agg(F.count("*"), F.sum("adet")).first()
        return f"{satir[0]} satır, adet toplamı {satir[1]}"
    except Exception as hata:
        return "okuma hatası: " + str(hata).splitlines()[0]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("islem", choices=("hazirla", "yaz", "oku"))
    ap.add_argument("--deney", type=calisma_kimligi, required=True)
    ap.add_argument("--kaynak", default=DELTA)
    ap.add_argument("--depo", default="s3a://tablolar/satis-kesme")
    ap.add_argument("--bicim", choices=("delta", "parquet"), default="delta", help="yaz işleminin hedefi")
    a = ap.parse_args()
    kok = f"{a.depo.rstrip('/')}/{a.deney}"
    spark = spark_oturumu(f"kesme-{a.islem}-{a.deney}")
    try:
        if a.islem == "oku":
            for bicim in ("delta", "parquet"):
                print(f"{bicim}: {ozet(spark, bicim, f'{kok}/{bicim}')}", flush=True)
            if spark.read.format("delta").load(f"{kok}/delta").count():
                from delta.tables import DeltaTable
                DeltaTable.forPath(spark, f"{kok}/delta").history().select("version", "operation").show()
            return
        veri = spark.read.format("delta").load(a.kaynak).select("siparis_id", "urun_id", "adet", "tarih")
        if a.islem == "yaz":
            veri = veri.withColumn("adet", F.col("adet") * 2).repartition(48)
        for bicim in (("delta", "parquet") if a.islem == "hazirla" else (a.bicim,)):
            print(f"YAZMA BAŞLIYOR {bicim}", flush=True)
            veri.write.format(bicim).mode("overwrite").save(f"{kok}/{bicim}")
            print(f"YAZMA BİTTİ {bicim}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
