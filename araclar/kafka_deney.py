import argparse
from datetime import datetime, timezone
import json
import re
from time import monotonic, sleep

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from ortak import KAFKA


def yeni_konu(konu, bolum):
    yonetici = AdminClient({"bootstrap.servers": KAFKA})
    istek = NewTopic(konu, num_partitions=bolum, replication_factor=1,
                    config={"message.timestamp.type": "LogAppendTime"})
    yonetici.create_topics([istek], operation_timeout=10)[konu].result(timeout=20)
    print(f"Konu hazır: {konu} ({bolum} bölüm)")


def bekle(sorgu, kabul, sure, aciklama):
    bitis = monotonic() + sure
    son = None
    while monotonic() < bitis:
        son = sorgu()
        if kabul(son):
            return son
        sleep(1)
    raise TimeoutError(f"{aciklama}. Son gözlem: {son}")


def dogrula(deney, konu, sure):
    from pano.depo import baglan, koleksiyonlar

    p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
    hatalar = []

    def teslim(hata, _):
        if hata:
            hatalar.append(str(hata))

    def gonder(deger):
        p.produce(konu, key=b"7:500", value=deger, on_delivery=teslim)
        bekleyen = p.flush(10)
        if bekleyen or hatalar:
            raise RuntimeError(f"Kafka yazma başarısız: bekleyen={bekleyen}, hatalar={hatalar}")

    simdi = datetime.now(timezone.utc)
    olay_zamani = simdi.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    saat = simdi.replace(minute=0, second=0, microsecond=0)

    def veri(kimlik, tur, adet):
        return json.dumps({
            "olay_zamani": olay_zamani, "siparis_id": f"S{kimlik:09}", "magaza_id": 7,
            "urun_id": 500, "adet": adet, "birim_fiyat": 10, "tur": tur,
        }).encode("utf-8")

    with baglan() as baglanti:
        stok, ciro = koleksiyonlar(baglanti)

        def stok_oku():
            return stok.find_one({"_id": f"{deney}:500"})

        def ciro_oku():
            return ciro.find_one({"deney": deney, "magaza_id": 7, "baslangic": saat})

        ilk = bekle(stok_oku, bool, sure, "Önce Spark akışını başlatın")
        if ciro_oku():
            raise ValueError("Doğrulama için kullanılmamış bir çalışma kimliği gerekli.")
        esik, miktar = ilk["esik"], ilk["stok"]
        hareketler = []
        if miktar < esik:
            hareketler.append((1, "stok_girisi", esik - miktar + 2))
            miktar = esik + 2
        satis_adedi = miktar - esik + 1
        hareketler.extend([(2, "satis", satis_adedi), (2, "satis", satis_adedi),
                           (3, "iade", 1), (4, "stok_girisi", 4)])
        tekil = set()
        net = 0
        mevcut = ilk["stok"]
        for kimlik, tur, adet in hareketler:
            gonder(veri(kimlik, tur, adet))
            if kimlik not in tekil:
                tekil.add(kimlik)
                mevcut += -adet if tur == "satis" else adet
                net += {"satis": adet, "iade": -adet, "stok_girisi": 0}[tur] * 1000
            bekle(stok_oku, lambda s: s and s["stok"] == mevcut and s["kritik"] == (mevcut < esik),
                  sure, f"Stok beklentisi karşılanmadı: ID {kimlik}, beklenen {mevcut}")
            bekle(ciro_oku, lambda c: c and c["net_kurus"] == net and c["olay_sayisi"] == len(tekil),
                  sure, f"Ciro beklentisi karşılanmadı: ID {kimlik}, beklenen {net} kuruş")
            print(f"{kimlik} · {tur} · stok {mevcut} · {net} kuruş · {len(tekil)} tekil olay", flush=True)


def main():
    ap = argparse.ArgumentParser(description="Yalıtılmış Kafka deney konusu ve zincir stok testi")
    ap.add_argument("islem", choices=("konu", "dogrula"))
    ap.add_argument("--deney", required=True)
    ap.add_argument("--bolum", default=8, type=int)
    ap.add_argument("--sure", default=180, type=int, help="Her MongoDB gözlemi için azami saniye")
    a = ap.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", a.deney) or min(a.bolum, a.sure) <= 0:
        ap.error("Çalışma kimliği geçersiz veya bölüm/süre değeri pozitif değil.")
    konu = f"satislar-{a.deney}"
    if a.islem == "konu":
        yeni_konu(konu, a.bolum)
    else:
        dogrula(a.deney, konu, a.sure)


if __name__ == "__main__":
    main()
