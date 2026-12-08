import argparse
from contextlib import redirect_stdout
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from olcum import yaz
from satis_ortak import DELTA, ROOT, calisma_kimligi, spark_oturumu


KESINTI = "BSM461: yazma deneyi kontrollu gorev arizasi"


def ozet(veri):
    return tuple(veri.agg(F.count("*"), F.sum("adet"), F.sum("urun_id")).first())


def calistir(spark, a):
    veri = spark.read.format("delta").load(a.kaynak).select("siparis_id", "urun_id", "adet")
    beklenen = ozet(veri)
    if beklenen[0] < 2:
        raise ValueError("Deney için en az iki kayıt gerekli. Önce toplu işi çalıştırın.")
    degisiklik = veri.filter("urun_id != 1")
    kirilacak = degisiklik.agg(F.max("siparis_id")).first()[0]
    if kirilacak is None:
        raise ValueError("Kesintiyi tetiklemek için ürün 1 dışında en az bir olay gerekli.")
    arizali = (degisiklik.repartitionByRange(4, "siparis_id")
               .withColumn("adet", F.when(F.col("siparis_id") == kirilacak, F.raise_error(F.lit(KESINTI)))
                           .otherwise(F.col("adet"))))
    metrik = a.kanit / "olcumler.csv"
    for bicim in ("delta", "parquet"):
        yol = f"{a.depo.rstrip('/')}/{a.deney}/{bicim}"
        veri.write.format(bicim).mode("errorifexists").save(yol)
        print(f"{bicim}: kesinti öncesi {ozet(spark.read.format(bicim).load(yol))}", flush=True)
        try:
            arizali.write.format(bicim).mode("overwrite").save(yol)
        except Exception as hata:
            if KESINTI not in str(hata):
                raise
            print(f"{bicim}: kontrollü görev arızası çıkışta gözlendi", flush=True)
        else:
            raise AssertionError(f"{bicim} yazması kontrollü arızaya rağmen tamamlandı.")

        try:
            sonra = ozet(spark.read.format(bicim).load(yol))
        except Exception as hata:
            if bicim == "delta":
                raise
            sonra = None
            print(f"{bicim}: kesinti sonrası okuma hatası: {str(hata).splitlines()[0]}", flush=True)
        print(f"{bicim}: kesinti sonrası {sonra}", flush=True)
        kosul = f"{a.deney}, {bicim}, başlangıç {beklenen[0]} satır, 4 yazma görevi"
        yaz(metrik, "Z7", "gorunur_satir", sonra[0] if sonra is not None else "okunamadi", "satır", kosul)
        if bicim == "delta":
            surum = DeltaTable.forPath(spark, yol).history(1).first().version
            print(f"Delta sürümü {surum}; eski satır sayısı, adet toplamı ve ürün kimliği toplamı korundu.")
            if sonra != beklenen or surum != 0:
                raise AssertionError("Kesilen Delta yazması son geçerli sürümü değiştirdi.")


def main():
    ap = argparse.ArgumentParser(description="Yarım kalan Delta ve Parquet yazmalarını yalıtılmış yollarda karşılaştırır")
    ap.add_argument("--deney", type=calisma_kimligi, required=True)
    ap.add_argument("--kaynak", default=DELTA)
    ap.add_argument("--depo", default="s3a://tablolar/satis-kesinti")
    ap.add_argument("--kanit", type=Path, default=ROOT / "kanit")
    a = ap.parse_args()
    a.kanit.mkdir(parents=True, exist_ok=True)
    spark = spark_oturumu(f"delta-kesinti-{a.deney}")
    try:
        with (a.kanit / f"delta-kesinti-{a.deney}.txt").open("w", encoding="utf-8") as dosya, redirect_stdout(dosya):
            calistir(spark, a)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
