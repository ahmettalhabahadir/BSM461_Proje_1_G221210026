from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from urllib.parse import parse_qs, urlsplit

from pymongo.errors import PyMongoError

from .depo import baglan, ciro_oku, deneyler_oku, koleksiyonlar, son_yazma_oku, stok_oku


DIZIN = Path(__file__).resolve().parent
DOSYALAR = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/pano.js": ("pano.js", "application/javascript; charset=utf-8"),
    "/pano.css": ("pano.css", "text/css; charset=utf-8"),
}


def tarihle(deger):
    if isinstance(deger, datetime):
        return deger.isoformat()
    raise TypeError(type(deger).__name__)


def isleyici(stok, ciro):
    class Pano(BaseHTTPRequestHandler):
        def yanit(self, durum, tur, icerik):
            self.send_response(durum)
            self.send_header("Content-Type", tur)
            self.send_header("Content-Length", str(len(icerik)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(icerik)

        def json_yanit(self, durum, veri):
            icerik = json.dumps(veri, ensure_ascii=False, default=tarihle).encode("utf-8")
            self.yanit(durum, "application/json; charset=utf-8", icerik)

        def do_GET(self):
            istek = urlsplit(self.path)
            if istek.path in DOSYALAR:
                dosya, tur = DOSYALAR[istek.path]
                self.yanit(HTTPStatus.OK, tur, (DIZIN / dosya).read_bytes())
                return
            if istek.path == "/api/deneyler":
                try:
                    self.json_yanit(HTTPStatus.OK, {"deneyler": deneyler_oku(stok)})
                except PyMongoError:
                    self.json_yanit(HTTPStatus.SERVICE_UNAVAILABLE, {"hata": "MongoDB yanıt vermiyor."})
                return
            if istek.path != "/api/pano":
                self.json_yanit(HTTPStatus.NOT_FOUND, {"hata": "Adres bulunamadı."})
                return
            sorgu = parse_qs(istek.query)
            deney = sorgu.get("deney", ["demo"])[0]
            try:
                if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", deney):
                    raise ValueError("Çalıştırma kimliği geçersiz.")
                magaza = int(sorgu["magaza_id"][0]) if "magaza_id" in sorgu else None
                if magaza is not None and not 1 <= magaza <= 20:
                    raise ValueError("Mağaza numarası 1–20 arasında olmalı.")
                mevcut = stok.find_one({"deney": deney}, {"_id": 1}) is not None
                self.json_yanit(HTTPStatus.OK, {
                    "hazir": mevcut,
                    "kritik_stok": stok_oku(stok, deney) if mevcut else [],
                    "saatlik_ciro": ciro_oku(ciro, deney, magaza) if mevcut else [],
                    "son_yazma": son_yazma_oku(stok, ciro, deney) if mevcut else None,
                    "simdi": datetime.now(timezone.utc),
                })
            except ValueError as hata:
                self.json_yanit(HTTPStatus.BAD_REQUEST, {"hata": str(hata)})
            except PyMongoError:
                self.json_yanit(HTTPStatus.SERVICE_UNAVAILABLE, {"hata": "MongoDB yanıt vermiyor."})

    return Pano


def main():
    with baglan() as baglanti:
        stok, ciro = koleksiyonlar(baglanti)
        with ThreadingHTTPServer(("0.0.0.0", 8050), isleyici(stok, ciro)) as sunucu:
            sunucu.serve_forever()


if __name__ == "__main__":
    main()
