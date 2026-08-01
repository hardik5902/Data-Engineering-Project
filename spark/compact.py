"""Compact small Iceberg data files. Micro-batch streaming writes (bronze/silver both
trigger every 10-15s) produce many small files fast — this rewrites them into larger
ones. Run periodically (e.g. hourly via cron/Dagster later), not continuously.

Usage: infra/wsl-spark/run_compact.sh [table ...]
Defaults to all four tables if none given.
"""

from __future__ import annotations

import sys

from spark.common.config import SparkConfig
from spark.common.session import CATALOG_NAME, get_spark_session

DEFAULT_TABLES = [
    f"{CATALOG_NAME}.bronze.events_raw",
    f"{CATALOG_NAME}.silver.edits",
    f"{CATALOG_NAME}.silver.revision_tags",
]


def compact(spark, table: str) -> None:
    print(f"Compacting {table}...")
    result = spark.sql(f"CALL {CATALOG_NAME}.system.rewrite_data_files(table => '{table}')")
    result.show(truncate=False)


def main() -> None:
    config = SparkConfig.from_env()
    spark = get_spark_session("compact", config)
    tables = sys.argv[1:] or DEFAULT_TABLES
    for table in tables:
        compact(spark, table)


if __name__ == "__main__":
    main()
