#!/usr/bin/env bash
# Executa o job ETL localmente (container da prova), sem AWS, sobre volume pequeno.
#   bash aws-lab/scripts/rodar_local.sh [volume] [dir_saida]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VOL="${1:-20000}"
OUT="${2:-${ROOT}/aws-lab/data/local}"
RAW="${OUT}/raw"
LAKE="${OUT}/lake"

rm -rf "${OUT}"
mkdir -p "${RAW}"
python3 "${ROOT}/gerar_dados.py" --modo escala --seed 42 --volume "${VOL}" --saida "${RAW}" \
  --formatos events.jsonl products.json reviews.jsonl
python3 "${ROOT}/aws-lab/scripts/injetar_sujeira.py" "${RAW}"

export SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_HOSTNAME=localhost
python3 "${ROOT}/aws-lab/job/etl_job.py" --raw_path "${RAW}" --lake_path "${LAKE}"

python3 - "${LAKE}" <<'EOF'
import sys, pandas as pd, glob, json
lake = sys.argv[1]
print("\n== gold/receita_por_categoria")
print(pd.read_parquet(f"{lake}/gold/receita_por_categoria").sort_values("category").to_string(index=False))
print("\n== gold/funil_por_categoria")
print(pd.read_parquet(f"{lake}/gold/funil_por_categoria").sort_values("category").to_string(index=False))
print("\n== quarentena (motivos)")
for t in ("events", "products", "reviews"):
    rows = [json.loads(l) for f in glob.glob(f"{lake}/quarentena/{t}/*.json") for l in open(f, encoding="utf-8")]
    print(t, pd.Series([r["motivo"] for r in rows], dtype=str).value_counts().to_dict())
EOF
