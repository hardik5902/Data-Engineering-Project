#!/bin/bash
# wsl -d Ubuntu -- bash infra/wsl-spark/run_query.sh "SELECT COUNT(*) FROM local.bronze.events_raw"
set -e
source "$(dirname "$0")/env.sh"
cd "$REPO_DIR"
exec "$SPARK_VENV_PYTHON" -m spark.query "$1"
