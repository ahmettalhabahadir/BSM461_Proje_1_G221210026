"""Akış koşusunun olay günlüğünden geç olayların gecikme dağılımı (Kafka zamanı - olay zamanı, dakika).

docker compose exec -T spark spark-submit analiz/gecikme_dagilimi.py --deney wm12g
Çıktı: kanit/akis/gecikme-<deney>.csv (dakika dilimi, olay sayısı)
"""
import argparse
import csv
from pathlib import Path

from pyspark.sql import functions as F

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "is"))
from satis_ortak import ROOT, akis_yollari, calisma_kimligi, spark_oturumu  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--deney", type=calisma_kimligi, required=True)
    ap.add_argument("--kanit", type=Path, default=ROOT / "kanit" / "akis")
    a = ap.parse_args()
    spark = spark_oturumu(f"gecikme-{a.deney}")
    try:
        olay = spark.read.format("delta").load(akis_yollari(a.deney)["olay"])
        gecikme = (F.unix_millis("kafka_zamani") - F.unix_millis("olay_zamani")) / 60000
        dilimler = (olay.select(F.floor(gecikme).alias("dakika")).groupBy("dakika").count()
                    .orderBy("dakika").collect())
        yol = a.kanit / f"gecikme-{a.deney}.csv"
        with open(yol, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["gecikme_dakika_alt", "olay"])
            for r in dilimler:
                w.writerow([r.dakika, r["count"]])
        toplam = sum(r["count"] for r in dilimler)
        gec = sum(r["count"] for r in dilimler if r.dakika >= 1)
        print(f"{yol}: {toplam} olay, 1 dakikadan geç {gec}, 12 dakikadan geç "
              f"{sum(r['count'] for r in dilimler if r.dakika >= 12)}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
