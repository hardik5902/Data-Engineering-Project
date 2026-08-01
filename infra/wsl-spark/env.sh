# Sourced by the run_*.sh scripts. Not meant to be run directly.
# REPO_DIR relies on `wsl -d Ubuntu -- bash infra/wsl-spark/run_X.sh` being invoked from
# the repo root on the Windows side — WSL inherits that as its initial working directory
# (translated to /mnt/c/...), so $(pwd) at script start is the repo root, no hardcoded
# Windows username/path needed.
export JAVA_HOME="$HOME/wikistream-kafka/jdk17"
export PATH="$JAVA_HOME/bin:$HOME/.local/bin:$PATH"
export REPO_DIR="$(pwd)"
export SPARK_VENV_PYTHON="$HOME/wikistream-spark/.venv/bin/python"
# Without these, PySpark's spawned worker processes fall back to system `python3`
# (3.12) while the driver runs the venv's 3.11 — confirmed the hard way via
# PYSPARK_RuntimeError: PYTHON_VERSION_MISMATCH the moment applyInPandasWithState
# actually shuffled data to a worker (the non-stateful bronze/silver jobs never hit
# this because they don't run Python UDFs on the executor side).
export PYSPARK_PYTHON="$SPARK_VENV_PYTHON"
export PYSPARK_DRIVER_PYTHON="$SPARK_VENV_PYTHON"
