import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Lock
from time import sleep

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F

from pano.depo import baglan, ciro_yaz, indeksleri_kur, koleksiyonlar, stok_yaz
from satis_ortak import (
    ALANLAR, BASLANGIC_STOK, ESIK, ROOT, akis_yollari, calisma_kimligi, hareketler,
    olaylari_coz, saatlik_ciro, spark_oturumu,
)


HAM_SEMA = "payload STRING, konu STRING, bolum INT, ofset LONG, kafka_zamani TIMESTAMP"
GUNLUK_ALANLAR = (*ALANLAR, "tarih", "konu", "bolum", "ofset", "kafka_zamani")
GUNLUK_KILIDI = Lock()


def raporla(hedef, veri):
    with GUNLUK_KILIDI:
        with hedef.open("a", encoding="utf-8") as dosya:
            dosya.write(json.dumps(veri, ensure_ascii=False) + "\n")


def stok_tabanini_oku(spark, a):
    baslangic = spark.read.schema("urun_id INT, baslangic_stok LONG").option("header", True).csv(a.baslangic_stok)
    if (baslangic.groupBy("urun_id").count().filter("count != 1").limit(1).count()
            or baslangic.filter("urun_id IS NULL OR baslangic_stok IS NULL OR baslangic_stok < 0").limit(1).count()
            or not baslangic.limit(1).count()):
        raise ValueError("Başlangıç stoğunda her ürün için geçerli ve tek miktar gerekli.")
    esikler = spark.read.parquet(a.esik)
    return (baslangic.join(esikler.select("urun_id", "esik"), "urun_id", "left")
            .select("urun_id", F.col("baslangic_stok").alias("stok"), F.coalesce("esik", F.lit(1)).alias("esik")))


def kafka_kaynagi(spark, a):
    return (
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.kafka)
        .option("subscribe", a.konu).option("startingOffsets", "earliest").option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", a.max_ofset).load()
        .selectExpr("CAST(value AS STRING) AS payload", "topic AS konu", "partition AS bolum",
                    "offset AS ofset", "timestamp AS kafka_zamani")
    )


def tekil_hareketler(spark, a):
    """Hızlı yol: geçerli olaylar, watermark içinde siparis_id'ye göre tekilleştirilmiş hareketler."""
    olaylar = (olaylari_coz(kafka_kaynagi(spark, a)).filter(F.col("kusur").isNull())
               .withWatermark("olay_zamani", f"{a.watermark_dakika} minutes")
               # Olay zamanı anahtarda olduğu için durum, watermark geçince silinir (tam tekrarlar aynı zamanı taşır).
               .dropDuplicates(["siparis_id", "olay_zamani"]))
    return hareketler(olaylar)


def ham_sorgusunu_baslat(spark, a, yollar):
    """Denetim yolu: ham kayıtları ve tekil olay günlüğünü Delta'ya yazar (toplu iş ve doğrulama için)."""
    def isleme(batch, batch_id):
        ham = batch.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            if ham.isEmpty():
                return
            # Aynı checkpoint'ten yeniden gelen yığın bu ham dosyaları tekrar eklemez.
            (ham.write.format("delta").mode("append").option("txnAppId", f"satis-ham-{a.deney}")
             .option("txnVersion", batch_id).save(yollar["ham"]))
            siralama = Window.partitionBy("siparis_id").orderBy("bolum", "ofset")
            aday = (olaylari_coz(ham).filter(F.col("kusur").isNull()).select(*GUNLUK_ALANLAR)
                    .withColumn("sira", F.row_number().over(siralama)).filter("sira = 1").drop("sira"))
            (DeltaTable.forPath(spark, yollar["olay"]).alias("hedef")
             .merge(aday.alias("girdi"), "hedef.siparis_id = girdi.siparis_id")
             .whenNotMatchedInsertAll().execute())
            if a.test_kes_batch == batch_id:
                raise RuntimeError(f"Deney kesintisi: yığın {batch_id} yazıldı, checkpoint onayı verilmedi.")
        finally:
            ham.unpersist()

    return (kafka_kaynagi(spark, a).writeStream.queryName("satis-ham").foreachBatch(isleme)
            .option("checkpointLocation", yollar["ham_checkpoint"])
            .trigger(processingTime=f"{a.denetim_tetik_s} seconds").start())


def stok_sorgusunu_baslat(spark, a, yollar, stok, taban, ilerleme):
    toplam = (tekil_hareketler(spark, a).groupBy("urun_id")
              .agg(F.sum("stok_farki").alias("fark")))

    def yayinla(batch, batch_id):
        satirlar = batch.collect()
        if not satirlar:
            return
        # Durum deposu çalıştırma başından beri net farkı tutar; MongoDB'ye mutlak stok yazılır.
        stok_yaz(stok, a.deney, ({"urun_id": r.urun_id, "stok": taban[r.urun_id][0] + r.fark,
                                  "esik": taban[r.urun_id][1]} for r in satirlar if r.urun_id in taban))
        raporla(ilerleme, {"tanim": "stok_guncelleme", "batchId": batch_id, "urun": len(satirlar),
                           "yazildi_ms": round(datetime.now(timezone.utc).timestamp() * 1000)})

    return (toplam.writeStream.queryName("satis-stok").outputMode("update").foreachBatch(yayinla)
            .option("checkpointLocation", yollar["stok_checkpoint"])
            .trigger(processingTime=f"{a.tetik_s} seconds").start())


def ciro_sorgusunu_baslat(spark, a, yollar, ciro, ilerleme):
    sorgu = saatlik_ciro(tekil_hareketler(spark, a)).select(
        "magaza_id", "net_kurus", "olay_sayisi",
        F.unix_seconds("window.start").alias("bas_epoch"), F.unix_seconds("window.end").alias("son_epoch"))

    def yayinla(batch, batch_id):
        belgeler = []
        for row in batch.collect():   # toLocalIterator bölüm başına ayrı iş açıyordu (8 bölüm → 8 iş)
            s = row.asDict()
            s["baslangic"] = datetime.fromtimestamp(s.pop("bas_epoch"), timezone.utc)
            s["bitis"] = datetime.fromtimestamp(s.pop("son_epoch"), timezone.utc)
            belgeler.append(s)
        ciro_yaz(ciro, a.deney, belgeler)
        if belgeler:
            raporla(ilerleme, {"tanim": "ciro_guncelleme", "batchId": batch_id, "pencere": len(belgeler),
                               "yazildi_ms": round(datetime.now(timezone.utc).timestamp() * 1000)})

    return (sorgu.writeStream.queryName("satis-ciro").outputMode("update").foreachBatch(yayinla)
            .option("checkpointLocation", yollar["ciro_checkpoint"])
            .trigger(processingTime=f"{a.tetik_s} seconds").start())


def calistir(spark, a, baglanti):
    yollar = akis_yollari(a.deney, a.depo)
    stok, ciro = koleksiyonlar(baglanti)
    indeksleri_kur(stok, ciro)
    a.kanit.mkdir(parents=True, exist_ok=True)
    ilerleme = a.kanit / f"akis-{a.deney}.jsonl"
    taban_df = stok_tabanini_oku(spark, a)
    taban_satir = [s.asDict() for s in taban_df.collect()]
    stok_yaz(stok, a.deney, taban_satir, ilk=True)
    taban = {s["urun_id"]: (s["stok"], s["esik"]) for s in taban_satir}
    if not DeltaTable.isDeltaTable(spark, yollar["olay"]):
        bos = olaylari_coz(spark.createDataFrame([], HAM_SEMA)).select(*GUNLUK_ALANLAR)
        bos.write.format("delta").mode("error").save(yollar["olay"])
    sorgular = []
    try:
        sorgular.append(ham_sorgusunu_baslat(spark, a, yollar))
        sorgular.append(stok_sorgusunu_baslat(spark, a, yollar, stok, taban, ilerleme))
        sorgular.append(ciro_sorgusunu_baslat(spark, a, yollar, ciro, ilerleme))
        gorulen = {}
        print(f"Akış hazır: {a.konu}, pano çalışma kimliği: {a.deney}", flush=True)
        while True:
            for sorgu in sorgular:
                if not sorgu.isActive:
                    hata = sorgu.exception()
                    if hata:
                        raise hata
                    raise RuntimeError(f"Akış beklenmedik biçimde sonlandı: {sorgu.name}")
                for sonuc in sorgu.recentProgress:
                    siralama = (sonuc["batchId"], sonuc["timestamp"])
                    if sorgu.name not in gorulen or siralama > gorulen[sorgu.name]:
                        gorulen[sorgu.name] = siralama
                        raporla(ilerleme, sonuc)
            sleep(1)
    except KeyboardInterrupt:
        print("Akış durduruluyor.", flush=True)
    finally:
        for sorgu in sorgular:
            if sorgu.isActive:
                sorgu.stop()


def main():
    ap = argparse.ArgumentParser(description="Satış olaylarından güncel stok ve saatlik ciro üretir")
    ap.add_argument("--deney", required=True, type=calisma_kimligi)
    ap.add_argument("--konu")
    ap.add_argument("--kafka", default="kafka:29092")
    ap.add_argument("--mongo")
    ap.add_argument("--depo", help="Deneyler için alternatif Delta ve checkpoint kökü")
    ap.add_argument("--baslangic-stok", default=BASLANGIC_STOK)
    ap.add_argument("--esik", default=ESIK)
    ap.add_argument("--watermark-dakika", type=int, default=32)
    ap.add_argument("--tetik-s", type=int, default=1, help="stok ve ciro sorgularının tetik aralığı")
    ap.add_argument("--denetim-tetik-s", type=int, default=10, help="ham Delta ve olay günlüğü yazımının tetik aralığı")
    ap.add_argument("--durum-deposu", choices=("hdfs", "rocksdb"), default="hdfs",
                    help="durumlu sorguların durum deposu (hdfs: Spark varsayılanı)")
    ap.add_argument("--max-ofset", type=int, default=100000)
    ap.add_argument("--test-kes-batch", type=int)
    ap.add_argument("--kanit", type=Path, default=ROOT / "kanit" / "ciktilar")
    a = ap.parse_args()
    a.konu = a.konu or f"satislar-{a.deney}"
    if min(a.watermark_dakika, a.tetik_s, a.denetim_tetik_s, a.max_ofset) < 1:
        ap.error("Watermark, tetik süresi ve en fazla ofset pozitif olmalı.")
    ayarlar = {}
    if a.durum_deposu == "rocksdb":
        # Changelog checkpoint'i: her yığında bölüm başına bütün durum dosyası yerine yalnız değişiklik günlüğü yazılır.
        ayarlar = {
            "spark.sql.streaming.stateStore.providerClass":
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
        }
    spark = spark_oturumu(f"satis-akis-{a.deney}", ayarlar)
    try:
        with baglan(a.mongo) as baglanti:
            calistir(spark, a, baglanti)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
