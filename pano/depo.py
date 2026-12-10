from datetime import datetime, timezone
import os

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne


def baglan(adres=None):
    return MongoClient(adres or os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"),
                       tz_aware=True, serverSelectionTimeoutMS=4000)


def koleksiyonlar(baglanti):
    db = baglanti["satis_takip"]
    return db["stok"], db["saatlik_ciro"]


def indeksleri_kur(stok, ciro):
    stok.create_index([("deney", ASCENDING), ("kritik", ASCENDING), ("stok", ASCENDING), ("urun_id", ASCENDING)])
    ciro.create_index([("deney", ASCENDING), ("magaza_id", ASCENDING), ("baslangic", DESCENDING)])
    ciro.create_index([("deney", ASCENDING), ("baslangic", DESCENDING), ("magaza_id", ASCENDING)])


def stok_yaz(koleksiyon, deney, satirlar, *, ilk=False):
    simdi = datetime.now(timezone.utc)
    islemler = []
    for s in satirlar:
        belge = {
            "deney": deney, "urun_id": s["urun_id"], "stok": s["stok"], "esik": s["esik"],
            "kritik": s["stok"] < s["esik"], "guncellendi": simdi,
        }
        alan = "$setOnInsert" if ilk else "$set"
        islemler.append(UpdateOne({"_id": f"{deney}:{s['urun_id']}"}, {alan: belge}, upsert=True))
    if islemler:
        koleksiyon.bulk_write(islemler, ordered=False)


def ciro_yaz(koleksiyon, deney, satirlar):
    simdi = datetime.now(timezone.utc)
    islemler = []
    for s in satirlar:
        bas, son = s["baslangic"], s["bitis"]
        anahtar = f"{deney}:{s['magaza_id']}:{bas.isoformat()}"
        belge = {
            "deney": deney, "magaza_id": s["magaza_id"], "baslangic": bas, "bitis": son,
            "net_kurus": s["net_kurus"], "olay_sayisi": s["olay_sayisi"], "guncellendi": simdi,
        }
        islemler.append(UpdateOne({"_id": anahtar}, {"$set": belge}, upsert=True))
    if islemler:
        koleksiyon.bulk_write(islemler, ordered=False)


def stok_oku(koleksiyon, deney):
    return list(koleksiyon.find({"deney": deney, "kritik": True}, {"_id": 0, "deney": 0})
                .sort([("stok", ASCENDING), ("urun_id", ASCENDING)]).limit(500))


def ciro_oku(koleksiyon, deney, magaza=None):
    filtre = {"deney": deney}
    if magaza is not None:
        filtre["magaza_id"] = magaza
    return list(koleksiyon.find(filtre, {"_id": 0, "deney": 0})
                .sort([("baslangic", DESCENDING), ("magaza_id", ASCENDING)]).limit(240))


def son_yazma_oku(stok, ciro, deney):
    """Bu çalıştırmaya yapılan en son yazma; pano akışın canlı mı durmuş mu olduğunu buradan söyler."""
    zamanlar = [b.get("guncellendi") for k in (stok, ciro)
                for b in k.find({"deney": deney}, {"_id": 0, "guncellendi": 1}).sort([("guncellendi", DESCENDING)]).limit(1)]
    zamanlar = [z for z in zamanlar if z is not None]
    return max(zamanlar) if zamanlar else None


def deneyler_oku(koleksiyon, sinir=50):
    """Stok yazılmış çalıştırma kimlikleri, en son güncellenen önce (pano açılışta bununla başlar)."""
    return [{"deney": r["_id"], "son": r["son"]} for r in koleksiyon.aggregate([
        {"$group": {"_id": "$deney", "son": {"$max": "$guncellendi"}}},
        {"$sort": {"son": -1}}, {"$limit": sinir},
    ])]
