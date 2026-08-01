"""Derives wiki.delayed_labels from labels.revert_edges: one row per (wiki, page_title,
target_rev_id) recording that a revision was reverted and when we first learned it —
the ground truth Phase 5's evaluation joins detector scores against.

A single target can accumulate multiple revert_edges (independent signals agreeing, or
genuinely reverted more than once) — this collapses to the first one seen per key
within the watermark window, same dropDuplicates-with-watermark pattern as
silver_parse.py. "First seen" is arrival/processing order, not strictly earliest
revert_ts — a reasonable approximation at this pipeline's micro-batch cadence, not a
hard guarantee.

Run via infra/wsl-spark/run_delayed_labels.sh.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from spark.common.config import SparkConfig
from spark.common.session import CATALOG_NAME, get_spark_session

EDGES_TABLE = f"{CATALOG_NAME}.labels.revert_edges"
LABELS_TABLE = f"{CATALOG_NAME}.labels.delayed_labels"


def ensure_table(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.labels")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {LABELS_TABLE} (
            wiki            STRING,
            page_title      STRING,
            target_rev_id   BIGINT,
            was_reverted    BOOLEAN,
            label_ts        TIMESTAMP,
            source          STRING
        ) USING iceberg
        PARTITIONED BY (days(label_ts))
    """)


def main() -> None:
    config = SparkConfig.from_env()
    spark = get_spark_session("delayed-labels", config)
    ensure_table(spark)

    edges = spark.readStream.format("iceberg").load(EDGES_TABLE)
    labels = (
        edges.withWatermark("revert_ts", config.late_arrival_tolerance)
        .dropDuplicates(["wiki", "page_title", "target_rev_id"])
        .select(
            "wiki",
            "page_title",
            "target_rev_id",
            F.lit(True).alias("was_reverted"),
            F.col("revert_ts").alias("label_ts"),
            F.col("method").alias("source"),
        )
    )

    query = (
        labels.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path("delayed-labels"))
        .trigger(processingTime="15 seconds")
        .toTable(LABELS_TABLE)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
