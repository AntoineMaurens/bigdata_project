#!/usr/bin/env bash
# Lance toute la pipeline et garde une trace horodatée de chaque étape dans logs/.
# Relancer ce script est sans risque : chaque étape écrase ses sorties (idempotent).
set -euo pipefail
cd "$(dirname "$0")/.."
source src/env.sh
mkdir -p logs
RUN_ID=$(date +%Y%m%d_%H%M%S)
step() {
  local name=$1; shift
  echo "=== [$(date '+%F %T %Z')] $name (namespace=${KUBERNETES_NAMESPACE:-local}) ===" | tee "logs/${RUN_ID}_${name}.log"
  "$@" 2>&1 | tee -a "logs/${RUN_ID}_${name}.log"
}
step 01_ingest     bash src/01_ingest.sh
step 02_profile    uv run python src/02_profile_duckdb.py
step 03_spark      uv run python src/03_spark_pipeline.py
step 04_verify     uv run python src/04_verify.py
step 05_benchmark  uv run python src/05_benchmark.py
echo "Terminé. Journaux : logs/${RUN_ID}_*.log"
