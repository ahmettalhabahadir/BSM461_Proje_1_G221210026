"""Uçtan uca gecikme: olay Kafka'ya yazıldığı andan panonun API'sinde göründüğü ana kadar.

Yük üreticisi çalışırken belirli aralıklarla iki tür işaretli olay gönderilir ve panonun kullandığı
GET /api/pano adresi 100 ms'de bir okunur:
  stok  · adet 100.000, birim fiyat 0 TL: ürün kritik listeye stok ≈ −100.000 ile girer (ciroyu değiştirmez)
  ciro  · adet 1, birim fiyat 1.000.000.000 TL: mağazanın o saatteki net cirosu 10^11 kuruş artar
          (tepe yükte bir mağazanın cirosu birkaç saniyede ~10^8 kuruş artar; 10^6 TL yanlış alarm veriyordu)
Başlangıç zamanı Kafka'nın teslim raporundaki LogAppendTime değeridir (konu bu zaman türüyle kurulur).
Tarayıcıda görünme süresi = ölçülen süre + panonun yenileme aralığı (en fazla).

docker compose exec -T araclar python araclar/uctan_uca.py --deney uctan-g --bekle 5 --adet 15
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from time import monotonic, sleep, time
from urllib.request import urlopen

from confluent_kafka import Producer

from ortak import KAFKA

# siparis_id kusur kuralına uyar (S + en az 9 rakam): S91… stok, S92… ciro denemesi
STOK_ADET, CIRO_FIYAT_TL = 100_000, 1_000_000_000
CIRO_ESIK_KURUS = CIRO_FIYAT_TL * 100 * 9 // 10


def pano(adres, deney, magaza=None):
    sorgu = f"deney={deney}" + (f"&magaza_id={magaza}" if magaza else "")
    with urlopen(f"{adres}/api/pano?{sorgu}", timeout=5) as yanit:
        return json.load(yanit)


def saat_basi(an):
    return an.replace(minute=0, second=0, microsecond=0)


def ciro_degeri(veri, baslangic):
    for s in veri["saatlik_ciro"]:
        an = datetime.fromisoformat(s["baslangic"].replace("Z", "+00:00"))
        if (an if an.tzinfo else an.replace(tzinfo=timezone.utc)) == baslangic:   # MongoDB saati UTC, dilimsiz döner
            return s["net_kurus"]
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--deney", required=True)
    ap.add_argument("--pano", default="http://pano-satis:8050")
    ap.add_argument("--adet", type=int, default=15, help="her türden kaç işaretli olay")
    ap.add_argument("--aralik", type=float, default=3.0, help="iki deneme arası saniye")
    ap.add_argument("--bekle", type=float, default=0, help="ilk denemeden önce saniye (yük başlasın)")
    ap.add_argument("--zaman-asimi", type=float, default=60)
    ap.add_argument("--cikti", type=Path)
    a = ap.parse_args()
    konu = f"satislar-{a.deney}"
    p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
    sleep(a.bekle)
    sonuc = []
    for i in range(a.adet):
        for tur in ("stok", "ciro"):
            magaza, urun = (1 + i % 20, 451 + i) if tur == "stok" else (1 + i % 20, 1)
            simdi = datetime.now(timezone.utc)
            onceki = ciro_degeri(pano(a.pano, a.deney, magaza), saat_basi(simdi)) if tur == "ciro" else None
            olay = {
                "olay_zamani": simdi.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                "siparis_id": f"S9{1 if tur == 'stok' else 2}{i:08}", "magaza_id": magaza, "urun_id": urun,
                "adet": STOK_ADET if tur == "stok" else 1,
                "birim_fiyat": 0 if tur == "stok" else CIRO_FIYAT_TL, "tur": "satis",
            }
            teslim = {}
            p.produce(konu, key=f"{magaza}:{urun}".encode(), value=json.dumps(olay).encode(),
                      on_delivery=lambda h, m: teslim.update(hata=h, ts=m.timestamp()[1] if not h else None))
            p.flush(10)
            if teslim.get("hata") or not teslim.get("ts"):
                raise RuntimeError(f"Kafka yazma başarısız: {teslim}")
            kafka_ms = teslim["ts"]
            bitis = monotonic() + a.zaman_asimi
            gorundu_ms = None
            while monotonic() < bitis:
                veri = pano(a.pano, a.deney, magaza if tur == "ciro" else None)
                if tur == "stok":
                    tamam = any(s["urun_id"] == urun and s["stok"] <= -STOK_ADET // 2 for s in veri["kritik_stok"])
                else:
                    tamam = ciro_degeri(veri, saat_basi(simdi)) - onceki >= CIRO_ESIK_KURUS
                if tamam:
                    gorundu_ms = round(time() * 1000)
                    break
                sleep(0.1)
            sure = None if gorundu_ms is None else (gorundu_ms - kafka_ms) / 1000
            sonuc.append({"tur": tur, "sira": i, "magaza_id": magaza, "urun_id": urun,
                          "kafka_ms": kafka_ms, "pano_api_ms": gorundu_ms, "sure_s": sure})
            print(f"{tur} {i}: {sure if sure is not None else 'görünmedi'} s", flush=True)
        sleep(a.aralik)
    ozet = {"deney": a.deney, "olcum": "Kafka LogAppendTime → GET /api/pano (100 ms yoklama)",
            "isaretli_olay": len(sonuc), "olcumler": sonuc}
    for tur in ("stok", "ciro"):
        s = sorted(r["sure_s"] for r in sonuc if r["tur"] == tur and r["sure_s"] is not None)
        ozet[tur] = {"olcum": len(s), "gorunmeyen": sum(1 for r in sonuc if r["tur"] == tur) - len(s),
                     "ortanca_s": s[len(s) // 2] if s else None,
                     "p95_s": s[min(len(s) - 1, int(0.95 * len(s)))] if s else None,
                     "en_cok_s": s[-1] if s else None}
    metin = json.dumps(ozet, ensure_ascii=False, indent=2)
    if a.cikti:
        a.cikti.parent.mkdir(parents=True, exist_ok=True)
        a.cikti.write_text(metin + "\n", encoding="utf-8")
    print("UCTAN_UCA " + json.dumps({k: ozet[k] for k in ("stok", "ciro")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
