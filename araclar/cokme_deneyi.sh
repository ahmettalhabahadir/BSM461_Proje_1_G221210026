#!/usr/bin/env bash
# Akış işini veri gelirken kill -9 ile çökertip aynı checkpoint'ten yeniden başlatır (Adım 11.5, Z8).
# Kullanım (proje kökünde, Git Bash / Linux / macOS):  ./araclar/cokme_deneyi.sh cokme-g
set -euo pipefail
DENEY=${1:-cokme}
GUNLUK=kanit/kirilma-deneyi-cokme.txt
ILERLEME=kanit/ciktilar/akis-$DENEY.jsonl
export MSYS_NO_PATHCONV=1
PY=python3; command -v python >/dev/null && PY=python
zaman() { date -u +%H:%M:%S; }
yaz() { echo "$(zaman) $*" | tee -a "$GUNLUK"; }
bekle_hazir() { for _ in $(seq 1 300); do grep -q "Akış hazır" "$1" && return; sleep 1; done; echo "Spark hazır olmadı" >&2; exit 1; }
yigin_sayisi() { "$PY" - "$ILERLEME" <<'EOF' 2>/dev/null || echo 0
import json, sys
b = set()
for l in open(sys.argv[1], encoding="utf-8"):
    try:
        r = json.loads(l)
    except ValueError:
        continue
    if r.get("name") == "satis-ham" and r.get("numInputRows", 0) > 0:
        b.add(r["batchId"])
print(len(b))
EOF
}

: > "$GUNLUK"
mkdir -p kanit/ciktilar
docker compose exec -T araclar python araclar/kafka_deney.py konu --deney "$DENEY" | tee -a "$GUNLUK"
docker compose exec -T spark spark-submit is/akis_satis.py --deney "$DENEY" > "kanit/ciktilar/akis-$DENEY-1.txt" 2>&1 &
bekle_hazir "kanit/ciktilar/akis-$DENEY-1.txt"
yaz "1. Spark çalıştırması hazır; üretici 150 s boyunca 50 olay/s gönderecek (geç veri: senaryo kartı)"
docker compose exec -T araclar python araclar/uretici.py --grup G221210026 --sablon satis --konu "satislar-$DENEY" \
    --satis-anahtari magaza-urun --hiz 50 --sure 150 > "kanit/ciktilar/uretici-$DENEY.txt" 2>&1 &
URETICI=$!
until [ "$(yigin_sayisi)" -ge 3 ]; do sleep 1; done
yaz "Veri içeren $(yigin_sayisi) ham yığını (10 s tetik) işlendi; Spark sürücüsü (JVM + Python) kill -9 ile öldürülüyor"
docker compose exec -T spark sh -c 'pkill -9 -f "[a]kis_satis.py --deney '"$DENEY"'"' || true
sleep 20
yaz "20 s kesintiden sonra aynı --deney (aynı checkpoint'ler) ile 2. Spark çalıştırması başlatılıyor"
docker compose exec -T spark spark-submit is/akis_satis.py --deney "$DENEY" > "kanit/ciktilar/akis-$DENEY-2.txt" 2>&1 &
bekle_hazir "kanit/ciktilar/akis-$DENEY-2.txt"
yaz "2. Spark çalıştırması hazır"
wait "$URETICI"
yaz "Üretici bitti: $(grep URETIM "kanit/ciktilar/uretici-$DENEY.txt")"
