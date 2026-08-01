#!/bin/bash
# One-shot job, exits when done. Run from the repo root:
#   wsl -d Ubuntu -- bash infra/wsl-spark/run_compact.sh [table ...]
set -e
source "$(dirname "$0")/env.sh"
cd "$REPO_DIR"
exec "$SPARK_VENV_PYTHON" -m spark.compact "$@"
