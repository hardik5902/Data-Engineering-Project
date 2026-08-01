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
  # 3.11, not 3.12: PySpark 3.5.x's require_minimum_pandas_version() imports
  # distutils, which was removed from the stdlib in 3.12 — confirmed the hard way,
  # applyInPandasWithState crashes with ModuleNotFoundError: distutils on 3.12.
  uv init --python 3.11 --no-workspace --name wikistream-spark
fi
# uv prioritizes .python-version over requires-python for interpreter selection —
# `uv init --python 3.11` writes both, but if this was run before that fix, force it.
echo "3.11" > .python-version
uv add pyspark==3.5.4 pandas pyarrow  # pandas/pyarrow needed for applyInPandasWithState (revert linker)

echo "Done. Verify with:"
echo "  wsl -d Ubuntu -- bash infra/wsl-spark/run_bronze.sh"
