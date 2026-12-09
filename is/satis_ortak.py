from functools import reduce
from pathlib import Path
import re

from pyspark.sql import SparkSession, functions as F, types as T


ROOT = Path(__file__).resolve().parents[1]
TZ = "Europe/Istanbul"
ALANLAR = (
    "olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur",
)
GRUP = "G221210026"
HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
BASLANGIC_STOK = "s3a://ham/satis_baslangic_stok.csv"
PARQUET = "s3a://islenmis/satis/"
DELTA = "s3a://tablolar/satis/"
ESIK = "s3a://islenmis/satis-esik/"
KARANTINA = "s3a://islenmis/satis-kusur/"

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DecimalType(12, 2)),
    T.StructField("tur", T.StringType()),
])


def spark_oturumu(ad, ayarlar=None):
    kurucu = SparkSession.builder.appName(ad).config("spark.sql.session.timeZone", "UTC")
    for anahtar, deger in (ayarlar or {}).items():
        kurucu = kurucu.config(anahtar, deger)
    return kurucu.getOrCreate()


def calisma_kimligi(deger):
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", deger):
        raise ValueError("Çalıştırma kimliği 1–40 küçük harf, rakam ve kısa çizgiden oluşmalı.")
    return deger


# Durumlu hızlı sorguların checkpoint'i yerel diskte (Docker volume): S3'te her yığında durum dosyası
# commit'i kopyala+sil olduğu için yığın 6-10 s sürüyordu (kanit/akis/s3-checkpoint-denemesi.txt).
DURUM_KOK = "file:///durum/satis-checkpoint"


def akis_yollari(kimlik, depo=None, durum=DURUM_KOK):
    calisma_kimligi(kimlik)
    if depo:
        kok = depo.rstrip("/") + "/" + kimlik
        return {isim: f"{kok}/{isim}" for isim in ("ham", "olay", "ham_checkpoint", "stok_checkpoint", "ciro_checkpoint")}
    return {
        "ham": f"s3a://ham/satis-akis/{kimlik}/",
        "olay": f"s3a://tablolar/satis-akis/{kimlik}/",
        "ham_checkpoint": f"s3a://islenmis/satis-checkpoint/{kimlik}/ham/",
        "stok_checkpoint": f"{durum.rstrip('/')}/{kimlik}/stok/",
        "ciro_checkpoint": f"{durum.rstrip('/')}/{kimlik}/ciro/",
    }


def olaylari_coz(ham):
    veri = (ham.withColumn("alanlar", F.from_json("payload", "map<string,string>"))
            .withColumn("olay", F.from_json("payload", SEMA))
            .select("*", "olay.*").drop("olay")
            .withColumn("olay_zamani", F.try_to_timestamp("olay_zamani")))
    eksik = reduce(lambda a, b: a | b, [~F.array_contains(F.map_keys("alanlar"), key) for key in ALANLAR])
    bos = reduce(lambda a, b: a | b, [
        F.element_at("alanlar", key).isNull() | (F.trim(F.element_at("alanlar", key)) == "")
        for key in ALANLAR
    ])
    gecersiz = (
        F.col("olay_zamani").isNull() | ~F.col("siparis_id").rlike(r"^S[0-9]{9,}$")
        | F.col("magaza_id").isNull() | ~F.col("magaza_id").between(1, 20)
        | F.col("urun_id").isNull() | ~F.col("urun_id").between(1, 500)
        | F.col("adet").isNull() | (F.col("adet") <= 0)
        | F.col("birim_fiyat").isNull() | (F.col("birim_fiyat") < 0)
        | ~F.col("tur").isin("satis", "iade", "stok_girisi")
    )
    return (veri.withColumn("kusur", F.when(F.col("alanlar").isNull(), "gecersiz_json")
                            .when(eksik, "eksik_alan").when(bos, "bos_deger").when(gecersiz, "gecersiz_deger"))
            .withColumn("tarih", F.to_date(F.from_utc_timestamp("olay_zamani", TZ)))
            .drop("alanlar"))


def hareketler(olaylar):
    tutar = (F.col("birim_fiyat") * F.col("adet") * 100).cast("long")
    return (olaylar.withColumn("stok_farki", F.when(F.col("tur") == "satis", -F.col("adet"))
                              .otherwise(F.col("adet")))
            .withColumn("ciro_kurus", F.when(F.col("tur") == "satis", tutar)
                        .when(F.col("tur") == "iade", -tutar).otherwise(F.lit(0))))


def urun_esikleri(olaylar):
    tuketim = (olaylar.filter(F.col("tur").isin("satis", "iade"))
               .groupBy("urun_id", F.window("olay_zamani", "10 minutes"))
               .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(-F.col("adet"))).alias("net")))
    # Boş veya net satış olmayan dilimler örnek büyüklüğünü yapay olarak artırmaz.
    return (tuketim.filter("net > 0").groupBy("urun_id")
            .agg(F.percentile_approx("net", 0.95).cast("long").alias("esik")))


def saatlik_ciro(olaylar):
    return (hareketler(olaylar).groupBy(F.window("olay_zamani", "1 hour"), "magaza_id")
            .agg(F.sum("ciro_kurus").alias("net_kurus"), F.count("*").alias("olay_sayisi")))
