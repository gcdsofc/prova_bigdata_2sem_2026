#!/usr/bin/env bash
# Operacao do pipeline no AWS Academy Learner Lab (us-east-1).
#
#   bash aws-lab/scripts/aws.sh identidade        # evidencia 1
#   bash aws-lab/scripts/aws.sh gerar [volume]    # gera o dataset em escala em aws-lab/data/escala
#   bash aws-lab/scripts/aws.sh upload            # envia para s3://<bucket>/raw/ (sem alteracao) - evidencia 3
#   bash aws-lab/scripts/aws.sh job               # roda o Glue Job e espera SUCCEEDED - evidencia 4
#   bash aws-lab/scripts/aws.sh crawler           # roda o crawler da gold e espera terminar
#   bash aws-lab/scripts/aws.sh athena            # cria tabelas de comparacao e roda as consultas - evidencia 5
#
# Le os nomes dos recursos dos outputs do Terraform (aws-lab/infra).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
INFRA="${ROOT}/aws-lab/infra"
DATA="${ROOT}/aws-lab/data/escala"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

tf_out() { terraform -chdir="${INFRA}" output -raw "$1"; }
ts() { echo "[$(date -u '+%Y-%m-%d %H:%M:%S UTC')] $*"; }

cmd_identidade() {
  ts "aws sts get-caller-identity"
  aws sts get-caller-identity --output json \
    | sed -E 's/("Account": ")[0-9]{8}/\1********/; s/(arn:aws:(iam|sts)::)[0-9]{8}/\1********/g'
}

cmd_gerar() {
  local vol="${1:-5000000}"
  ts "gerando dataset em escala (volume=${vol}) em ${DATA}"
  python3 "${ROOT}/gerar_dados.py" --modo escala --seed 42 --volume "${vol}" --saida "${DATA}" \
    --formatos events.jsonl events.parquet products.json products.parquet reviews.jsonl features.parquet titles.txt
  du -sh "${DATA}"/*
}

cmd_upload() {
  local b; b="$(tf_out bucket_name)"
  ts "upload raw -> s3://${b}/raw/<base>/ (arquivos sem alteracao, uma pasta por base)"
  local f pasta
  for f in "${DATA}"/*; do
    case "$(basename "${f}")" in
      events.jsonl) pasta=events ;;
      events.parquet) pasta=events_parquet ;;
      products.json) pasta=products ;;
      products.parquet) pasta=products_parquet ;;
      reviews.jsonl) pasta=reviews ;;
      features.parquet) pasta=features ;;
      titles.txt) pasta=titles ;;
      *) continue ;;
    esac
    aws s3 cp "${f}" "s3://${b}/raw/${pasta}/$(basename "${f}")" --only-show-errors
  done
  ts "aws s3 ls s3://${b}/raw/ --recursive --human-readable --summarize"
  aws s3 ls "s3://${b}/raw/" --recursive --human-readable --summarize
}

cmd_job() {
  local j run st
  j="$(tf_out glue_job_name)"
  run="$(aws glue start-job-run --job-name "${j}" --query JobRunId --output text)"
  ts "job ${j} iniciado: ${run}"
  while true; do
    st="$(aws glue get-job-run --job-name "${j}" --run-id "${run}" --query JobRun.JobRunState --output text)"
    ts "estado: ${st}"
    case "${st}" in
      SUCCEEDED) break ;;
      FAILED|ERROR|TIMEOUT|STOPPED)
        aws glue get-job-run --job-name "${j}" --run-id "${run}" --query JobRun.ErrorMessage --output text
        exit 1 ;;
    esac
    sleep 30
  done
  aws glue get-job-run --job-name "${j}" --run-id "${run}" \
    --query 'JobRun.{Estado:JobRunState,Inicio:StartedOn,Fim:CompletedOn,Segundos:ExecutionTime,Workers:NumberOfWorkers,Tipo:WorkerType,DPUSeconds:DPUSeconds}' \
    --output table
}

cmd_crawler() {
  local c st
  c="$(tf_out glue_crawler_name)"
  ts "crawler ${c} iniciado"
  aws glue start-crawler --name "${c}"
  sleep 20
  while true; do
    st="$(aws glue get-crawler --name "${c}" --query Crawler.State --output text)"
    ts "estado: ${st}"
    [ "${st}" = "READY" ] && break
    sleep 20
  done
  aws glue get-tables --database-name "$(tf_out glue_database)" --query 'TableList[].Name' --output table
}

athena_query() {
  local sql="$1" wg qid st
  wg="$(tf_out athena_workgroup)"
  qid="$(aws athena start-query-execution --work-group "${wg}" \
        --query-execution-context Database="$(tf_out glue_database)" \
        --query-string "${sql}" --query QueryExecutionId --output text)"
  while true; do
    st="$(aws athena get-query-execution --query-execution-id "${qid}" --query QueryExecution.Status.State --output text)"
    case "${st}" in SUCCEEDED|FAILED|CANCELLED) break ;; esac
    sleep 2
  done
  ts "consulta ${qid}: ${st}"
  aws athena get-query-execution --query-execution-id "${qid}" \
    --query 'QueryExecution.Statistics.{BytesEscaneados:DataScannedInBytes,MsExecucao:EngineExecutionTimeInMillis}' --output table
  [ "${st}" = "SUCCEEDED" ] && aws athena get-query-results --query-execution-id "${qid}" --output text | head -30
}

cmd_athena() {
  local b; b="$(tf_out bucket_name)"
  ts "Consulta da gold (evidencia 5)"
  athena_query "SELECT category, revenue, pedidos FROM gold_receita_por_categoria ORDER BY revenue DESC"

  ts "Tabelas para comparar organizacao fisica (mesma tabela events)"
  athena_query "CREATE EXTERNAL TABLE IF NOT EXISTS raw_events_json (event_id string, user_id bigint, product_id bigint, event_type string, price double, ts bigint)
    ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe' LOCATION 's3://${b}/raw/events/'"
  athena_query "CREATE EXTERNAL TABLE IF NOT EXISTS silver_events (event_id string, user_id bigint, product_id bigint, event_type string, price double, ts bigint, event_time timestamp, dt date)
    PARTITIONED BY (mes string) STORED AS PARQUET LOCATION 's3://${b}/silver/events/'"
  athena_query "MSCK REPAIR TABLE silver_events"

  ts "A) JSON bruto, sem particao"
  athena_query "SELECT event_type, COUNT(*) n, ROUND(SUM(price),2) receita FROM raw_events_json WHERE ts BETWEEN 1704067200 AND 1706745599 GROUP BY event_type"
  ts "B) Parquet particionado por mes (poda de particao + colunar)"
  athena_query "SELECT event_type, COUNT(*) n, ROUND(SUM(price),2) receita FROM silver_events WHERE mes = '2024-01' GROUP BY event_type"
}

case "${1:-}" in
  identidade) cmd_identidade ;;
  gerar) shift; cmd_gerar "$@" ;;
  upload) cmd_upload ;;
  job) cmd_job ;;
  crawler) cmd_crawler ;;
  athena) cmd_athena ;;
  *) sed -n '2,12p' "$0"; exit 1 ;;
esac
