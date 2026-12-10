#!/usr/bin/env bash
# Interface de Execucao da prova:
#   ./run.sh <estagio> --input <entrada> --output <saida>
#   ./run.sh api --input <diretorio> [--port <porta>]
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="${PYTHON:-python3}"
export PYTHONPATH="${ROOT}/src${PYTHONPATH:+:${PYTHONPATH}}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$PY}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PY}"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export SPARK_LOCAL_HOSTNAME="${SPARK_LOCAL_HOSTNAME:-localhost}"
export PYTHONUNBUFFERED=1

# Sem rede (docker --network none) o hostname do container nao resolve e a JVM
# perde segundos em cada InetAddress.getLocalHost(). Se possivel, mapeia-o para loopback.
if command -v hostname >/dev/null 2>&1; then
  _h="$(hostname 2>/dev/null || true)"
  if [ -n "${_h}" ] && [ -w /etc/hosts ] && ! grep -qw -- "${_h}" /etc/hosts 2>/dev/null; then
    echo "127.0.0.1 ${_h}" >> /etc/hosts 2>/dev/null || true
  fi
fi
exec "$PY" -m mercadofacil.cli "$@"
