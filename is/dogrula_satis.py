from datetime import datetime, timezone
import json

from pyspark.sql import functions as F

from satis_ortak import hareketler, olaylari_coz, saatlik_ciro, spark_oturumu, urun_esikleri
from toplu_satis import sorular


def calistir(spark):
    baz = {
        "olay_zamani": "2026-12-03T12:00:00.000Z", "siparis_id": "S000000001",
        "magaza_id": 7, "urun_id": 80, "adet": 8, "birim_fiyat": 10, "tur": "satis",
    }
    iade = {**baz, "siparis_id": "S000000002", "adet": 1, "tur": "iade"}
    stok = {**baz, "siparis_id": "S000000003", "adet": 4, "tur": "stok_girisi"}
    eksik = {k: v for k, v in baz.items() if k != "adet"}
    olaylar = [baz, baz, iade, stok, eksik, {**baz, "birim_fiyat": None},
               {**baz, "olay_zamani": "hatalı"}, {**baz, "adet": 0}]
    satirlar = [json.dumps(o) for o in olaylar] + ["{bozuk"]
    girdi = spark.range(1).select(F.explode(F.array(*(F.lit(s) for s in satirlar))).alias("payload"))
    cozulmus = olaylari_coz(girdi).cache()
    try:
        kusur = {r.kusur: r["count"] for r in cozulmus.groupBy("kusur").count().collect()}
        assert kusur == {None: 4, "eksik_alan": 1, "bos_deger": 1, "gecersiz_deger": 2, "gecersiz_json": 1}, kusur
        tekil = cozulmus.filter("kusur IS NULL").dropDuplicates(["siparis_id"])
        farklar = [r.stok_farki for r in hareketler(tekil).orderBy("siparis_id").select("stok_farki").collect()]
        assert farklar == [-8, 1, 4] and 10 + farklar[0] < 3 and 10 + sum(farklar) == 7, farklar
        ciro = saatlik_ciro(tekil).select("*", F.unix_seconds("window.start").alias("bas_epoch")).first()
        assert ciro.net_kurus == 7000 and ciro.olay_sayisi == 3, ciro
        assert ciro.bas_epoch == int(datetime(2026, 12, 3, 12, tzinfo=timezone.utc).timestamp()), ciro
        assert urun_esikleri(tekil).first().esik == 7

        urun = spark.sql("SELECT 80 AS urun_id, 'ev' AS kategori, 'marka-01' AS marka")
        magaza = spark.sql("SELECT 7 AS magaza_id, 'Sakarya' AS sehir")
        ilk10, iade_orani = sorular(tekil, urun, magaza)
        assert ilk10.first().satis_adedi == 8
        assert iade_orani.first().iade_orani == 0.125
        assert tekil.filter(F.col("tarih") == "2026-12-03").count() == 3
    finally:
        cozulmus.unpersist()
    print("Satış doğrulandı: 4 kusur sınıfı, tekil stok 7, net ciro 70 TL, eşik 7, iade oranı %12,5.")


def main():
    spark = spark_oturumu("dogrula-satis")
    try:
        calistir(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
