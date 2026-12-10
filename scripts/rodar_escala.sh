#!/usr/bin/env bash
# Gera o dataset em escala, roda o pipeline e o job ETL sobre ele (medicoes para a documentacao).
#   RAW=/tmp/escala ART=aws-lab/data/artefatos_escala bash scripts/rodar_escala.sh [volume]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VOL="${1:-5000000}"
RAW="${RAW:-${ROOT}/aws-lab/data/escala}"
ART="${ART:-${ROOT}/aws-lab/data/artefatos_escala}"
LAKE="${LAKE:-$(dirname "${RAW}")/lake_escala}"
t() { local s; s=$(date +%s); "$@"; echo "[tempo] $(( $(date +%s) - s )) s: $*"; }

[ -f "${RAW}/events.jsonl" ] || t python3 "${ROOT}/gerar_dados.py" --modo escala --seed 42 --volume "${VOL}" --saida "${RAW}"
echo "== tamanhos (bytes)"; ls -l "${RAW}"; du -sb "${RAW}"
echo "== linhas"; wc -l "${RAW}"/*.jsonl "${RAW}/titles.txt"
python3 -c "import json;print('products', len(json.load(open('${RAW}/products.json'))))"

rm -rf "${ART}"; mkdir -p "${ART}"
MF_PIPELINE_KEEP="${ART}" t "${ROOT}/run.sh" pipeline --input "${RAW}" --output "${ART}/pipeline_summary.json"
cat "${ART}/pipeline_summary.json" "${ART}/dashboard_dataset.csv" "${ART}/event_counts.csv"
head -5 "${ART}/wordcount.csv"; wc -l "${ART}/revenue_by_user.csv"

t python3 "${ROOT}/aws-lab/job/etl_job.py" --raw_path "${RAW}" --lake_path "${LAKE}"
echo "== tamanho do lake (bytes)"; du -sb "${LAKE}"/silver/* "${LAKE}"/gold/* "${LAKE}/silver/events"
ls "${LAKE}/silver/events" | wc -l
