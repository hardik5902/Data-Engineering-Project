"""Silver: parse bronze's raw JSON into typed, deduped tables.

recentchange and revision-tags-change have materially different schemas (see
docs/field_inventory.md and plan.md §3) — handled as two separate typed pipelines
writing to two separate tables, per plan.md's explicit instruction not to force them
into one shape.

Known gap, confirmed by recon: recentchange carries no `page_id` and no anonymous-user
flag. `silver.edits` keys on `page_title` instead of `page_id` (see
docs/decisions/0001-partition-key.md) and derives `user_is_anon` from a regex heuristic
on the username looking like an IP address — Wikimedia doesn't expose this directly on
this stream. That heuristic is imperfect (misses some IPv6 forms) and is a known,
accepted limitation, not an oversight.

Run via infra/wsl-spark/run_silver.sh.
"""

from __future__ import annotations

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from spark.common.config import SparkConfig
from spark.common.session import CATALOG_NAME, get_spark_session

BRONZE_TABLE = f"{CATALOG_NAME}.bronze.events_raw"
EDITS_TABLE = f"{CATALOG_NAME}.silver.edits"
REVISION_TAGS_TABLE = f"{CATALOG_NAME}.silver.revision_tags"

# Matches IPv4/IPv6 (legacy anonymous editors, still seen on some wikis) and Wikimedia's
# IP-masking temp-account format "~YYYY-NNNNN-NN" (the 2024-2025 rollout that replaced
# raw IPs for anonymous editors on most wikis — confirmed present in real data: e.g.
# "~2026-42472-43". The original IP-only regex silently missed 100% of anon edits on
# wikis that migrated, which is exactly the kind of stale assumption Phase 0 exists to catch).
IP_PATTERN = (
    r"^(\d{1,3}\.){3}\d{1,3}$"
    r"|^([0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}$"
    r"|^~\d{4}-\d+-\d+$"
)


def ensure_tables(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {EDITS_TABLE} (
            wiki            STRING,
            page_title      STRING,
            namespace       INT,
            rev_id          BIGINT,
            parent_rev_id   BIGINT,
            user_name       STRING,
            user_is_bot     BOOLEAN,
            user_is_anon    BOOLEAN,
            comment         STRING,
            byte_delta      INT,
            event_ts        TIMESTAMP,
            ingest_ts       TIMESTAMP,
            ingest_lag_ms   BIGINT
        ) USING iceberg
        PARTITIONED BY (days(event_ts))
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {REVISION_TAGS_TABLE} (
            wiki            STRING,
            page_id         BIGINT,
            page_title      STRING,
            page_namespace  INT,
            rev_id          BIGINT,
            rev_parent_id   BIGINT,
            rev_sha1        STRING,
            user_name       STRING,
            user_is_bot     BOOLEAN,
            tags            ARRAY<STRING>,
            comment         STRING,
            event_ts        TIMESTAMP,
            ingest_ts       TIMESTAMP,
            ingest_lag_ms   BIGINT
        ) USING iceberg
        PARTITIONED BY (days(event_ts))
    """)


def build_edits_stream(spark, config: SparkConfig):
    bronze = spark.readStream.format("iceberg").load(BRONZE_TABLE)
    rc = bronze.filter(F.col("kafka_topic") == config.topic_recentchange)
    p = F.col("payload")

    parsed = rc.select(
        F.get_json_object(p, "$.wiki").alias("wiki"),
        F.get_json_object(p, "$.type").alias("_type"),
        F.get_json_object(p, "$.title").alias("page_title"),
        F.get_json_object(p, "$.namespace").cast("int").alias("namespace"),
        F.get_json_object(p, "$.revision.new").cast("long").alias("rev_id"),
        F.get_json_object(p, "$.revision.old").cast("long").alias("parent_rev_id"),
        F.get_json_object(p, "$.user").alias("user_name"),
        F.get_json_object(p, "$.bot").cast("boolean").alias("user_is_bot"),
        F.get_json_object(p, "$.comment").alias("comment"),
        F.get_json_object(p, "$.length.new").cast("int").alias("_len_new"),
        F.get_json_object(p, "$.length.old").cast("int").alias("_len_old"),
        F.timestamp_seconds(F.get_json_object(p, "$.timestamp").cast("long")).alias("event_ts"),
        F.col("ingest_ts"),
    ).filter(
        (F.col("_type") == "edit") & F.col("rev_id").isNotNull()
    ).select(
        "wiki", "page_title", "namespace", "rev_id", "parent_rev_id",
        "user_name",
        "user_is_bot",
        F.col("user_name").rlike(IP_PATTERN).alias("user_is_anon"),
        "comment",
        (F.col("_len_new") - F.col("_len_old")).alias("byte_delta"),
        "event_ts", "ingest_ts",
        ((F.col("ingest_ts").cast("double") - F.col("event_ts").cast("double")) * 1000)
            .cast("long").alias("ingest_lag_ms"),
    )

    return (
        parsed.withWatermark("event_ts", config.late_arrival_tolerance)
        .dropDuplicates(["wiki", "rev_id"])
    )


def build_revision_tags_stream(spark, config: SparkConfig):
    bronze = spark.readStream.format("iceberg").load(BRONZE_TABLE)
    tags_stream = bronze.filter(F.col("kafka_topic") == config.topic_revision_tags)
    p = F.col("payload")

    parsed = tags_stream.select(
        F.get_json_object(p, "$.database").alias("wiki"),
        F.get_json_object(p, "$.page_id").cast("long").alias("page_id"),
        F.get_json_object(p, "$.page_title").alias("page_title"),
        F.get_json_object(p, "$.page_namespace").cast("int").alias("page_namespace"),
        F.get_json_object(p, "$.rev_id").cast("long").alias("rev_id"),
        F.get_json_object(p, "$.rev_parent_id").cast("long").alias("rev_parent_id"),
        F.get_json_object(p, "$.rev_sha1").alias("rev_sha1"),
        F.get_json_object(p, "$.performer.user_text").alias("user_name"),
        F.get_json_object(p, "$.performer.user_is_bot").cast("boolean").alias("user_is_bot"),
        F.from_json(F.get_json_object(p, "$.tags"), ArrayType(StringType())).alias("tags"),
        F.get_json_object(p, "$.comment").alias("comment"),
        F.to_timestamp(F.get_json_object(p, "$.rev_timestamp")).alias("event_ts"),
        F.col("ingest_ts"),
    ).filter(
        F.col("rev_id").isNotNull()
    ).withColumn(
        "ingest_lag_ms",
        ((F.col("ingest_ts").cast("double") - F.col("event_ts").cast("double")) * 1000).cast("long"),
    )

    return (
        parsed.withWatermark("event_ts", config.late_arrival_tolerance)
        .dropDuplicates(["wiki", "rev_id"])
    )


def main() -> None:
    config = SparkConfig.from_env()
    spark = get_spark_session("silver-parse", config)
    ensure_tables(spark)

    edits_query = (
        build_edits_stream(spark, config)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path("silver-edits"))
        .trigger(processingTime="15 seconds")
        .toTable(EDITS_TABLE)
    )
    tags_query = (
        build_revision_tags_stream(spark, config)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path("silver-revision-tags"))
        .trigger(processingTime="15 seconds")
        .toTable(REVISION_TAGS_TABLE)
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
