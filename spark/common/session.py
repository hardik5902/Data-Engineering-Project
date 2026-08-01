from __future__ import annotations

from pyspark.sql import SparkSession

from spark.common.config import SparkConfig

ICEBERG_RUNTIME_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"

CATALOG_NAME = "local"


def get_spark_session(app_name: str, config: SparkConfig, enable_codegen: bool = False) -> SparkSession:
    """Single-node Spark with the Iceberg extension and a filesystem-backed Hadoop
    catalog (no metastore — fine for local dev, not for a shared/multi-writer setup).

    `enable_codegen` defaults to False: ad-hoc SQL (query.py's WHERE/GROUP BY) hit a
    reproducible JVM SIGSEGV with it on (G1GC barrier + JIT-compiled
    GeneratedIteratorForCodegenStage1, on this WSL2/Temurin-17 combination). But
    revert_linker.py needs it *on* — with it off, its groupBy-into-applyInPandasWithState
    shuffle hits a *different* crash, ClassCastException: ColumnarBatchRow cannot be
    cast to UnsafeRow (codegen normally does that row-format conversion; disabling
    Iceberg vectorization did not avoid it, so the cast isn't coming from Iceberg's
    reader specifically). The two failure modes turned out to be mutually exclusive
    on this setup, not simultaneously avoidable — each job picks whichever setting
    doesn't crash it, rather than forcing one global answer.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(config.spark_master)
        .config("spark.jars.packages", ",".join([ICEBERG_RUNTIME_PACKAGE, KAFKA_PACKAGE]))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", config.warehouse_path)
        .config("spark.sql.defaultCatalog", CATALOG_NAME)
        .config("spark.sql.shuffle.partitions", "4")  # single-node dev, default 200 is wasteful
        .config("spark.driver.memory", "2g")
        .config("spark.sql.codegen.wholeStage", "true" if enable_codegen else "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
