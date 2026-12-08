import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from statistics import mean
from zlib import crc32
import random

from grup import senaryo, tohum
from uretici import kafka_anahtar, kirlet, uretec, zaman_damgasi


def on_olcum(grup, ornek):
    r = random.Random(tohum(grup))
    uret = uretec("satis", r, grup)
    kart = senaryo(grup, "satis")
    baslangic = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
    boyutlar, kusurlar = [], Counter()
    bolumler = {key: [0] * 8 for key in ("urun", "magaza", "magaza-urun")}
    for i in range(ornek):
        simdi = baslangic + timedelta(milliseconds=i * 20)
        gecikme = r.uniform(30, kart["gec_en_fazla_dk"] * 60) if r.random() < kart["gec_orani"] else 0
        olay_zamani = simdi - timedelta(seconds=gecikme)
        kayit = {"olay_zamani": zaman_damgasi(olay_zamani), **kirlet(uret(olay_zamani), r, 0.002)}
        boyutlar.append(len(json.dumps(kayit, ensure_ascii=False).encode("utf-8")))
        if r.random() < 0.002:
            kusurlar["tekrar"] += 1
        if len(kayit) != 7:
            kusurlar["eksik_alan"] += 1
        elif None in kayit.values():
            kusurlar["bos_deger"] += 1
        else:
            for key, dagilim in bolumler.items():
                bayt = kafka_anahtar(kayit, "urun_id", key)
                dagilim[crc32(bayt) % len(dagilim)] += 1
    gunluk_olay = kart["hiz"] * 86400
    ortalama_bayt = mean(boyutlar)
    senaryo_bayt = gunluk_olay * kart["saklama_gun"] * ortalama_bayt
    return {
        "yontem": "Kit üreticisi, bellek içi UTF-8 JSON örneği ve CRC32 simülasyonu",
        "grup": grup,
        "ornek_olay": ornek,
        "ortalama_bayt": ortalama_bayt,
        "kusur_sayilari": dict(kusurlar),
        "kafka_on_simulasyon": {
            key: {"bolum_sayilari": dagilim, "en_dolu_bolum_bolu_ortalama": round(max(dagilim) / mean(dagilim), 4)}
            for key, dagilim in bolumler.items()
        },
        "senaryo": {
            **kart, "gunluk_olay": gunluk_olay,
            "tepe_olay_sn": kart["hiz"] * kart["tepe_carpan"],
            "saklama_tb_1000_tabanli": round(senaryo_bayt / 1e12, 6),
            "saklama_tb_10x": round(senaryo_bayt * 10 / 1e12, 6),
            "saklama_tb_100x": round(senaryo_bayt * 100 / 1e12, 6),
        },
    }


def main():
    ap = argparse.ArgumentParser(description="Kit üreticisiyle Kafka çalıştırmadan ilk boyut ve bölümleme hesabı")
    ap.add_argument("--grup", default="B231210038")
    ap.add_argument("--ornek", type=int, default=10000)
    a = ap.parse_args()
    if a.ornek < 10:
        ap.error("Örnek en az 10 olay olmalı.")
    print(json.dumps(on_olcum(a.grup, a.ornek), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
