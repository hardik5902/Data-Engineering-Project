"""Bronze: Kafka -> Iceberg, append only, no parsing. A faithful tape of everything
that arrived on wiki.recentchange.raw and wiki.revision_tags.raw.

Run via infra/wsl-spark/run_bronze.sh (needs the WSL PySpark env + the JDK from
infra/wsl-kafka, and a reachable Kafka broker).
"""

from __future__ import annotations

from pyspark.sql import functions as F

from spark.common.config import SparkConfig
from spark.common.session import CATALOG_NAME, get_spark_session

TABLE = f"{CATALOG_NAME}.bronze.events_raw"


def ensure_table(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            ingest_ts       TIMESTAMP,
            kafka_topic     STRING,
            kafka_partition INT,
            kafka_offset    BIGINT,
            payload         STRING
        ) USING iceberg
        PARTITIONED BY (days(ingest_ts))
    """)


def main() -> None:
    config = SparkConfig.from_env()
    spark = get_spark_session("bronze-ingest", config)
    ensure_table(spark)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", f"{config.topic_recentchange},{config.topic_revision_tags}")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    value_str = F.col("value").cast("string")
    parsed = raw.select(
        # ingest_ts comes from the producer envelope ({"ingest_ts": ..., "payload": ...}),
        # not Kafka's own message timestamp — this is receipt time at the producer, per
        # plan.md's bronze schema, and is what ingest_lag_ms gets computed from in silver.
        F.timestamp_seconds(F.get_json_object(value_str, "$.ingest_ts").cast("double")).alias("ingest_ts"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.get_json_object(value_str, "$.payload").alias("payload"),
    )

    query = (
        parsed.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path("bronze"))
        .trigger(processingTime="10 seconds")
        .toTable(TABLE)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
