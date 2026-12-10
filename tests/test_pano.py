from datetime import datetime, timezone
import json
import unittest

from pymongo.errors import ServerSelectionTimeoutError

from pano.sunucu import isleyici


class BellekKoleksiyonu:
    def __init__(self, data):
        self.data = data

    def matches(self, filtre):
        if filtre.get("deney") == "kesinti":
            raise ServerSelectionTimeoutError("MongoDB bağlantı deneyi")
        return [r for r in self.data if all(r.get(k) == v for k, v in filtre.items())]

    def find_one(self, filtre, _):
        return next(iter(self.matches(filtre)), None)

    def aggregate(self, _):
        son = {}
        for r in self.data:
            son[r["deney"]] = max(son.get(r["deney"], r["guncellendi"]), r["guncellendi"])
        return [{"_id": d, "son": t} for d, t in sorted(son.items(), key=lambda x: x[1], reverse=True)]

    def find(self, filtre, projection):
        return BellekImleci({k: v for k, v in r.items() if projection.get(k, 1)} for r in self.matches(filtre))


class BellekImleci(list):
    def sort(self, _):
        return self

    def limit(self, sayi):
        return self[:sayi]


class PanoTesti(unittest.TestCase):
    def setUp(self):
        stok = BellekKoleksiyonu([
            {"deney": "demo", "kritik": True, "urun_id": 80, "stok": 2, "esik": 3,
             "guncellendi": datetime(2026, 12, 3, 12, 5, tzinfo=timezone.utc)},
            {"deney": "tepe", "kritik": False, "urun_id": 81, "stok": 9, "esik": 3,
             "guncellendi": datetime(2026, 12, 4, 9, 0, tzinfo=timezone.utc)},
        ])
        ciro = BellekKoleksiyonu([
            {"deney": "demo", "magaza_id": 7, "net_kurus": 7000,
             "baslangic": datetime(2026, 12, 3, 12, tzinfo=timezone.utc),
             "guncellendi": datetime(2026, 12, 3, 12, 6, tzinfo=timezone.utc)}
        ])
        self.handler = isleyici(stok, ciro)

    def get(self, path):
        sonuclar = []
        nesne = self.handler.__new__(self.handler)
        nesne.yanit = lambda durum, tur, veri: sonuclar.append((durum, tur, veri))
        nesne.path = path
        nesne.do_GET()
        (durum, tur, veri), = sonuclar
        return durum, json.loads(veri) if tur.startswith("application/json") else veri

    def test_statics(self):
        self.assertIn(b'<html lang="tr">', self.get("/")[1])
        self.assertIn(b"/api/pano?", self.get("/pano.js")[1])
        self.assertIn(b"/api/deneyler", self.get("/pano.js")[1])
        self.assertIn(b"grid-template-columns", self.get("/pano.css")[1])

    def test_pano_hazir_ve_magaza_filtresi(self):
        durum, veri = self.get("/api/pano?deney=demo&magaza_id=7")
        self.assertEqual(durum, 200)
        self.assertTrue(veri["hazir"])
        self.assertEqual(veri["kritik_stok"], [{"kritik": True, "urun_id": 80, "stok": 2, "esik": 3,
                                                "guncellendi": "2026-12-03T12:05:00+00:00"}])
        self.assertEqual(veri["saatlik_ciro"][0]["net_kurus"], 7000)
        self.assertEqual(veri["saatlik_ciro"][0]["baslangic"], "2026-12-03T12:00:00+00:00")
        self.assertEqual(veri["son_yazma"], "2026-12-03T12:06:00+00:00")
        self.assertIn("simdi", veri)
        self.assertEqual(self.get("/api/pano?deney=demo&magaza_id=8")[1]["saatlik_ciro"], [])

    def test_deneyler_en_yeni_once(self):
        durum, veri = self.get("/api/deneyler")
        self.assertEqual(durum, 200)
        self.assertEqual([d["deney"] for d in veri["deneyler"]], ["tepe", "demo"])
        self.assertEqual(veri["deneyler"][0]["son"], "2026-12-04T09:00:00+00:00")

    def test_bos_ve_hata_durumlari(self):
        self.assertFalse(self.get("/api/pano?deney=yeni")[1]["hazir"])
        for yol, durum in (("/api/pano?magaza_id=21", 400), ("/api/pano?deney=kesinti", 503), ("/yok", 404)):
            with self.subTest(yol=yol):
                self.assertEqual(self.get(yol)[0], durum)


if __name__ == "__main__":
    unittest.main()
