"""Aynı satış kayıtlarını farklı anahtarlarla gerçek Kafka bölümlerine yollar."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import random

from confluent_kafka import Producer

from grup import tohum
from kafka_deney import yeni_konu
from ortak import KAFKA
from uretici import kafka_anahtar, uretec, zaman_damgasi


def olc(grup, adet, bolum, kimlik):
    uret = uretec("satis", random.Random(tohum(grup)), grup)
    simdi = datetime.now(timezone.utc)
    kayitlar = [{"olay_zamani": zaman_damgasi(simdi), **uret(simdi)} for _ in range(adet)]
    veriler = [json.dumps(k, ensure_ascii=False).encode("utf-8") for k in kayitlar]
    uretici = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
    olcumler = {}
    for bicim in ("urun", "magaza", "magaza-urun"):
        konu = f"satislar-{kimlik}-{bicim}"
        yeni_konu(konu, bolum)
        sayac, hatalar = Counter(), []

        def onay(hata, mesaj):
            if hata is None:
                sayac[mesaj.partition()] += 1
            else:
                hatalar.append(str(hata))

        for kayit, veri in zip(kayitlar, veriler):
            anahtar = kafka_anahtar(kayit, "urun_id", bicim)
            while True:
                try:
                    uretici.produce(konu, value=veri, key=anahtar, on_delivery=onay)
                    break
                except BufferError:
                    uretici.poll(1)
        kalan = uretici.flush(30)
        if kalan or hatalar or sum(sayac.values()) != adet:
            raise RuntimeError(f"{konu} beklenen {adet}, onaylanan {sum(sayac.values())}, kalan {kalan}, hata {hatalar[:3]}")
        dagilim = [sayac[i] for i in range(bolum)]
        olcumler[bicim] = {
            "konu": konu, "bolum_basina_onaylanan": dagilim,
            "en_dolu_bolum_bolu_ortalama": round(max(dagilim) / (adet / bolum), 4),
        }
    return {"grup": grup, "olay_adedi": adet, "bolum": bolum, "dagilim": olcumler}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--grup", default="G221210026")
    ap.add_argument("--adet", type=int, default=10000)
    ap.add_argument("--bolum", type=int, default=8)
    ap.add_argument("--kimlik", required=True)
    ap.add_argument("--cikti", type=Path, default=Path("kanit/kafka-bolum-olcumu.json"))
    a = ap.parse_args()
    import re

    if min(a.adet, a.bolum) <= 0 or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,29}", a.kimlik):
        ap.error("Bölüm ve olay adedi pozitif, deney kimliği 1–30 küçük harf veya rakam olmalı.")
    sonuc = olc(a.grup, a.adet, a.bolum, a.kimlik)
    a.cikti.parent.mkdir(parents=True, exist_ok=True)
    metin = json.dumps(sonuc, ensure_ascii=False, indent=2) + "\n"
    a.cikti.write_text(metin, encoding="utf-8")
    print(metin, end="")


if __name__ == "__main__":
    main()
