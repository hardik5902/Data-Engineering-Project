"""Phase 3: link reverts back to the revisions they undo, hours after the fact, with
bounded per-page state. The stateful decision logic lives in spark/revert_logic.py
(pure Python, independently unit-tested) — this module is the thin PySpark plumbing
around it: reading silver.edits + silver.revision_tags, keying by (wiki, page_title)
(recentchange has no page_id — see docs/decisions/0001-partition-key.md; page_title is
the one identifier both silver tables carry), and driving the state machine via
applyInPandasWithState.

Run via infra/wsl-spark/run_revert_linker.sh.
"""

from __future__ import annotations

import json

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark.common.config import SparkConfig
from spark.common.session import CATALOG_NAME, get_spark_session
from spark.revert_logic import RevisionEvent, detect_reverts, update_buffer

EDITS_TABLE = f"{CATALOG_NAME}.silver.edits"
REVISION_TAGS_TABLE = f"{CATALOG_NAME}.silver.revision_tags"
EDGES_TABLE = f"{CATALOG_NAME}.labels.revert_edges"

STATE_TTL_MS = 6 * 60 * 60 * 1000  # 6 hours, matching plan.md's revert-linker spec

INPUT_SCHEMA = StructType([
    StructField("wiki", StringType()),
    StructField("page_title", StringType()),
    StructField("rev_id", LongType()),
    StructField("parent_rev_id", LongType()),
    StructField("event_ts", DoubleType()),
    StructField("source", StringType()),
    StructField("tags", ArrayType(StringType())),
    StructField("sha1", StringType()),
    StructField("comment", StringType()),
])

STATE_SCHEMA = StructType([StructField("buffer_json", StringType())])

OUTPUT_SCHEMA = StructType([
    StructField("wiki", StringType()),
    StructField("page_title", StringType()),
    StructField("target_rev_id", LongType()),
    StructField("revert_rev_id", LongType()),
    StructField("method", StringType()),
    StructField("confidence", StringType()),
    StructField("revert_ts", TimestampType()),
])


def ensure_table(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.labels")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {EDGES_TABLE} (
            wiki            STRING,
            page_title      STRING,
            target_rev_id   BIGINT,
            revert_rev_id   BIGINT,
            method          STRING,
            confidence      STRING,
            revert_ts       TIMESTAMP
        ) USING iceberg
    """)  # deliberately unpartitioned — see docs/experiments/phase-3-revert-linker.md


def build_input_stream(spark, config: SparkConfig):
    # vectorization-enabled=false as a per-read option, not a session config: the
    # session-level spark.sql.iceberg.vectorization.enabled had no effect on streaming
    # reads specifically (confirmed — the ClassCastException: ColumnarBatchRow cannot
    # be cast to UnsafeRow persisted with it set either way). Streaming Iceberg scans
    # apparently don't honor that session config, only the per-read option.
    edits = spark.readStream.format("iceberg").option("vectorization-enabled", "false").load(EDITS_TABLE)
    edits_mapped = edits.select(
        F.col("wiki"),
        F.col("page_title"),
        F.col("rev_id"),
        F.col("parent_rev_id"),
        F.col("event_ts").cast("double").alias("event_ts"),
        F.lit("edit").alias("source"),
        F.lit(None).cast(ArrayType(StringType())).alias("tags"),
        F.lit(None).cast(StringType()).alias("sha1"),
        F.col("comment"),
    )

    tags = spark.readStream.format("iceberg").option("vectorization-enabled", "false").load(REVISION_TAGS_TABLE)
    tags_mapped = tags.select(
        F.col("wiki"),
        F.col("page_title"),
        F.col("rev_id"),
        F.col("rev_parent_id").alias("parent_rev_id"),
        F.col("event_ts").cast("double").alias("event_ts"),
        F.lit("tag").alias("source"),
        F.col("tags"),
        F.col("rev_sha1").alias("sha1"),
        F.col("comment"),
    )

    return edits_mapped.unionByName(tags_mapped)


def _scalar_or_none(value):
    """pandas/Arrow represent a missing value as None for object-dtype columns in some
    batches and as float('nan') in others (depends on whether the column has any
    non-null values at all in that particular micro-batch) — confirmed the hard way,
    comment arrived as NaN and broke a regex .search() expecting str-or-None.
    `pd.isna` on an array (tags) raises ambiguously, so this only ever gets scalars.
    """
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def _row_to_event(row) -> RevisionEvent:
    parent = _scalar_or_none(row["parent_rev_id"])
    tags = row["tags"]
    return RevisionEvent(
        rev_id=int(row["rev_id"]),
        parent_rev_id=None if parent is None else int(parent),
        event_ts=float(row["event_ts"]),
        source=row["source"],
        tags=list(tags) if tags is not None and not (isinstance(tags, float) and pd.isna(tags)) else None,
        sha1=_scalar_or_none(row["sha1"]),
        comment=_scalar_or_none(row["comment"]),
    )


def _empty_output() -> pd.DataFrame:
    return _typed_output(pd.DataFrame(columns=[f.name for f in OUTPUT_SCHEMA.fields]))


REVERT_REV_ID_UNKNOWN = -1  # sentinel — see _typed_output


def _typed_output(df: pd.DataFrame) -> pd.DataFrame:
    # revert_rev_id is genuinely nullable (tag_reverted_flag_unmatched has no known
    # reverter) — but a real SQL NULL there crashes Iceberg's Parquet writer with
    # "Value at index is null" inside ColumnarBatchRow.getLong(), which doesn't
    # null-check before reading. Confirmed this isn't a pandas dtype issue: tried
    # plain object dtype, float64/NaN, and pandas' nullable "Int64" — all three hit
    # the identical crash, so the bug is downstream of pandas, in how Iceberg's
    # SparkParquetWriters reads a ColumnarBatchRow specifically (the representation
    # applyInPandasWithState's Arrow-based output uses) versus a plain InternalRow,
    # where it apparently works fine. Sidestepping with a sentinel is less pure than a
    # real NULL, but avoids relying on a library bug being fixed to ship this. -1 is
    # not a valid rev_id, so it's unambiguous; downstream consumers should treat it as
    # "reverter unknown", not "reverter is revision -1".
    df["target_rev_id"] = df["target_rev_id"].astype("int64")
    df["revert_rev_id"] = df["revert_rev_id"].fillna(REVERT_REV_ID_UNKNOWN).astype("int64")
    return df


def revert_linker_func(key, pdf_iter, state):
    wiki, page_title = key

    if state.hasTimedOut:
        state.remove()
        return

    if state.exists:
        (buffer_json,) = state.get
        buffer = [RevisionEvent(**d) for d in json.loads(buffer_json)]
    else:
        buffer = []

    batches = [pdf for pdf in pdf_iter if len(pdf) > 0]
    if not batches:
        state.setTimeoutDuration(STATE_TTL_MS)
        yield _empty_output()
        return

    all_rows = pd.concat(batches, ignore_index=True).sort_values("event_ts")

    out_rows = []
    for _, row in all_rows.iterrows():
        new_event = _row_to_event(row)
        for edge in detect_reverts(buffer, new_event):
            out_rows.append({
                "wiki": wiki,
                "page_title": page_title,
                "target_rev_id": edge.target_rev_id,
                "revert_rev_id": edge.revert_rev_id,
                "method": edge.method,
                "confidence": edge.confidence,
                "revert_ts": pd.Timestamp.fromtimestamp(edge.revert_ts, "UTC"),
            })
        buffer = update_buffer(buffer, new_event)

    state.update((json.dumps([e.__dict__ for e in buffer]),))
    state.setTimeoutDuration(STATE_TTL_MS)

    if out_rows:
        yield _typed_output(pd.DataFrame(out_rows))
    else:
        yield _empty_output()


def main() -> None:
    config = SparkConfig.from_env()
    spark = get_spark_session("revert-linker", config, enable_codegen=True)
    ensure_table(spark)

    input_stream = build_input_stream(spark, config)

    edges = (
        input_stream.groupBy("wiki", "page_title")
        .applyInPandasWithState(
            revert_linker_func,
            outputStructType=OUTPUT_SCHEMA,
            stateStructType=STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
        )
    )

    query = (
        edges.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", config.checkpoint_path("revert-linker"))
        .trigger(processingTime="15 seconds")
        .toTable(EDGES_TABLE)
    )

    # Phase 3's acceptance criterion is "emit state size as a gauge" — this project has
    # no Grafana wired up for Spark yet (only the producer's Prometheus /metrics), so
    # v1 logs Spark's own authoritative state-store size (numRowsTotal — the real
    # count of buffered per-page ring buffers currently held) every ~20s instead of a
    # scraped metric. The number is real Spark instrumentation either way; only the
    # transport is simplified.
    while query.isActive:
        query.awaitTermination(20)
        progress = query.lastProgress
        if progress and progress.get("stateOperators"):
            for op in progress["stateOperators"]:
                print(
                    f"STATE_SIZE numRowsTotal={op.get('numRowsTotal')} "
                    f"memoryUsedBytes={op.get('memoryUsedBytes')} "
                    f"batchId={progress.get('batchId')}",
                    flush=True,
                )


if __name__ == "__main__":
    main()
