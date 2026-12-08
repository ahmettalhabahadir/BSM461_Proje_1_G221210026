"""Kesme deneyi için S3 önekini izler; yeni veri dosyası görünür görünmez çıkar.

Kullanım: python araclar/kesme_bekle.py --onek satis-kesme/kesme-3m/parquet/
Çıkış anında taban dosya sayısını ve yeni görülen dosya sayısını yazar.
"""
import argparse
from time import monotonic, sleep

from ortak import s3


def dosyalar(istemci, kova, onek):
    sayfa = istemci.get_paginator("list_objects_v2")
    return {o["Key"] for p in sayfa.paginate(Bucket=kova, Prefix=onek) for o in p.get("Contents", [])
            if o["Key"].endswith(".parquet")}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--kova", default="tablolar")
    ap.add_argument("--onek", required=True)
    ap.add_argument("--sure", type=float, default=300)
    a = ap.parse_args()
    istemci = s3()
    taban = dosyalar(istemci, a.kova, a.onek)
    bitis = monotonic() + a.sure
    while monotonic() < bitis:
        yeni = dosyalar(istemci, a.kova, a.onek) - taban
        if yeni:
            print(f"taban {len(taban)} dosya; yeni {len(yeni)} veri dosyası göründü: {sorted(yeni)[0]}", flush=True)
            return
        sleep(0.2)
    raise SystemExit("Süre doldu: yeni dosya görülmedi.")


if __name__ == "__main__":
    main()
