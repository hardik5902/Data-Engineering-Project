"""Ad-hoc SQL against the Iceberg warehouse, for verification/debugging (row counts,
dedup checks, etc.) — not part of the pipeline. Phase 6 will replace this with a proper
DuckDB/FastAPI serving layer.

Usage: infra/wsl-spark/run_query.sh "SELECT COUNT(*) FROM local.bronze.events_raw"
"""

from __future__ import annotations

import sys

from spark.common.config import SparkConfig
from spark.common.session import get_spark_session


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: run_query.sh \"<SQL>\"", file=sys.stderr)
        sys.exit(1)
    config = SparkConfig.from_env()
    spark = get_spark_session("query", config)
    spark.sql(sys.argv[1]).show(200, truncate=False)


if __name__ == "__main__":
    main()
