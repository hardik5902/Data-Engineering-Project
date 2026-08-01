#!/bin/bash
# One-time setup: a separate uv-managed Python env for PySpark inside WSL, reusing the
# JDK already installed for Kafka (infra/wsl-kafka). Kept isolated from both the
# Windows-side .venv (different OS, can't share binaries) and the Kafka install
# (different concern) — same pattern as infra/wsl-kafka, installed outside the repo
# under $HOME so it isn't duplicated onto the Windows filesystem.
#
# Run: wsl -d Ubuntu -- bash infra/wsl-spark/install.sh
set -e

if [ ! -x "$HOME/.local/bin/uv" ]; then
  echo "Installing uv..."
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="$HOME/.local/bin:$PATH"

if [ ! -d "$HOME/wikistream-kafka/jdk17" ]; then
  echo "ERROR: expected a JDK at ~/wikistream-kafka/jdk17 (installed by infra/wsl-kafka/install.sh)." >&2
  echo "Run that first — Spark and Kafka share the same JDK." >&2
  exit 1
fi

ROOT="$HOME/wikistream-spark"
mkdir -p "$ROOT"
cd "$ROOT"
if [ ! -f pyproject.toml ]; then
  uv init --python 3.12 --no-workspace --name wikistream-spark
fi
uv add pyspark==3.5.4

echo "Done. Verify with:"
echo "  wsl -d Ubuntu -- bash infra/wsl-spark/run_bronze.sh"
