#!/bin/bash
# Streaming job — runs until stopped (Ctrl+C or kill). Run from the repo root:
#   wsl -d Ubuntu -- bash infra/wsl-spark/run_bronze.sh
set -e
source "$(dirname "$0")/env.sh"
cd "$REPO_DIR"
exec "$SPARK_VENV_PYTHON" -m spark.bronze_ingest
