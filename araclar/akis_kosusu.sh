#!/usr/bin/env bash
# Tek bir akış deneyini baştan sona yürütür: konu → Spark → üretici → birikimin tükenmesi → durdurma → ölçüm.
# Kullanım (proje kökünde, Git Bash / Linux / macOS):
#   ./araclar/akis_kosusu.sh <deney> <olay/s> <saniye> [--spark "<akis_satis.py ek argümanları>"] [--uretici "<uretici.py ek argümanları>"]
# Örnek: ./araclar/akis_kosusu.sh wm12 200 180 --spark "--watermark-dakika 12"
set -euo pipefail
DENEY=$1; HIZ=$2; SURE=$3; shift 3
SPARK_EK=""; URETICI_EK=""
while [ $# -gt 0 ]; do
    case $1 in
        --spark) SPARK_EK=$2; shift 2 ;;
        --uretici) URETICI_EK=$2; shift 2 ;;
        *) echo "bilinmeyen argüman: $1" >&2; exit 2 ;;
    esac
done
export MSYS_NO_PATHCONV=1
C=kanit/ciktilar
mkdir -p "$C" kanit/akis
PY=python3; command -v python >/dev/null && PY=python
okunan() { "$PY" - "$C/akis-$DENEY.jsonl" <<'EOF' 2>/dev/null || echo 0
import json, sys
toplam = {}
for satir in open(sys.argv[1], encoding="utf-8"):
    try:
        r = json.loads(satir)
    except ValueError:
        continue
    if r.get("name") in ("satis-stok", "satis-ciro", "satis-ham"):
        toplam.setdefault(r["name"], {})[r["batchId"]] = r.get("numInputRows", 0)
print(min((sum(v.values()) for v in toplam.values()), default=0) if len(toplam) == 3 else 0)
EOF
}

docker compose exec -T araclar python araclar/kafka_deney.py konu --deney "$DENEY"
# shellcheck disable=SC2086
docker compose exec -T spark spark-submit is/akis_satis.py --deney "$DENEY" $SPARK_EK > "$C/akis-$DENEY-konsol.txt" 2>&1 &
for _ in $(seq 1 300); do grep -q "Akış hazır" "$C/akis-$DENEY-konsol.txt" && break; sleep 1; done
grep -q "Akış hazır" "$C/akis-$DENEY-konsol.txt" || { echo "Spark hazır olmadı" >&2; exit 1; }
# shellcheck disable=SC2086
docker compose exec -T araclar python araclar/uretici.py --grup G221210026 --sablon satis --konu "satislar-$DENEY" \
    --satis-anahtari magaza-urun --hiz "$HIZ" --sure "$SURE" $URETICI_EK > "$C/uretici-$DENEY.txt" 2>&1
ONAY=$("$PY" -c "import json,sys; print(json.loads([l for l in open(sys.argv[1], encoding='utf-8') if l.startswith('URETIM ')][-1][7:])['onaylanan'])" "$C/uretici-$DENEY.txt")
echo "Üretici bitti: $ONAY kayıt onaylandı; üç sorgunun da tüketmesi bekleniyor"
for _ in $(seq 1 600); do [ "$(okunan)" -ge "$ONAY" ] && break; sleep 2; done
sleep 12   # son yığınların MongoDB yazması ve watermark'ın ilerlemesi için
docker compose exec -T spark sh -c 'pkill -INT -f "[a]kis_satis.py --deney '"$DENEY"' "; pkill -INT -f "[a]kis_satis.py --deney '"$DENEY"'$"' || true
for _ in $(seq 1 60); do docker compose exec -T spark sh -c 'pgrep -f "[a]kis_satis.py --deney '"$DENEY"'"' >/dev/null || break; sleep 2; done
docker compose exec -T spark spark-submit is/olcum_akis.py --deney "$DENEY" --uretim "$C/uretici-$DENEY.txt" \
    --kanit kanit/akis --ilerleme "$C/akis-$DENEY.jsonl" ${DOGRULA:+--dogrula} > "$C/olcum-$DENEY.txt" 2>&1 || true
grep -E "DENETİM|AssertionError|Error" "$C/olcum-$DENEY.txt" | head -3 || true
echo "Özet: kanit/akis/ozet-$DENEY.json"
