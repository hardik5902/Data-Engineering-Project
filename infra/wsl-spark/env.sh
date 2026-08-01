# Sourced by the run_*.sh scripts. Not meant to be run directly.
# REPO_DIR relies on `wsl -d Ubuntu -- bash infra/wsl-spark/run_X.sh` being invoked from
# the repo root on the Windows side — WSL inherits that as its initial working directory
# (translated to /mnt/c/...), so $(pwd) at script start is the repo root, no hardcoded
# Windows username/path needed.
export JAVA_HOME="$HOME/wikistream-kafka/jdk17"
export PATH="$JAVA_HOME/bin:$HOME/.local/bin:$PATH"
export REPO_DIR="$(pwd)"
export SPARK_VENV_PYTHON="$HOME/wikistream-spark/.venv/bin/python"
