"""Streaming queries: Kafka -> bronze -> silver (+ late, quarantine) -> gold.

Every query has its own checkpoint. The checkpoint stores which Kafka offsets / Delta
versions were processed and the aggregation state, and the Delta sink commits each
micro-batch atomically with its batch id. Together that gives exactly-once results:
kill the job at any point, restart it, and nothing is lost or counted twice.
"""

from __future__ import annotations

import logging
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from .. import transforms as T
from ..config import checkpoint_path, settings, table_path
from ..spark import is_delta_table

log = logging.getLogger("wikistream.streaming")


def _trigger() -> dict:
    return {"processingTime": f"{settings()['streaming']['trigger_seconds']} seconds"}


def _wait_for_table(spark: SparkSession, path: str, timeout_s: int = 900) -> None:
    """A downstream stream can't start until its upstream Delta table has its first commit."""
    waited = 0
    while not is_delta_table(spark, path):
        if waited == 0:
            log.info("Waiting for %s to be created by the upstream query...", path)
        if waited >= timeout_s:
            raise TimeoutError(f"{path} never appeared")
        time.sleep(10)
        waited += 10


def _write(df, name: str, table: str, partition_col: str, output_mode: str = "append") -> StreamingQuery:
    return (
        df.writeStream.format("delta")
        .queryName(name)
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint_path(name))
        .partitionBy(partition_col)
        .trigger(**_trigger())
        .start(table_path(table))
    )


def start_bronze(spark: SparkSession) -> StreamingQuery:
    """Raw Kafka records, untouched, plus Kafka coordinates for lineage and replay."""
    k, s = settings()["kafka"], settings()["streaming"]
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("subscribe", k["topic"])
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", s["max_offsets_per_trigger"])
        .option("failOnDataLoss", str(s["fail_on_data_loss"]).lower())
        .load()
    )
    bronze = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    ).withColumn("ingest_date", F.to_date("ingest_time"))
    return _write(bronze, "bronze_recentchange", "bronze_recentchange", "ingest_date")


def start_silver(spark: SparkSession) -> list[StreamingQuery]:
    """Parse, validate, route: good on-time events -> silver (deduped), too-late -> late table,
    broken -> quarantine. Nothing is silently dropped except Wikimedia's canary test events."""
    s = settings()["streaming"]
    _wait_for_table(spark, table_path("bronze_recentchange"))

    parsed = T.with_reject_reason(T.drop_canary(T.parse_recentchange(
        spark.readStream.format("delta").load(table_path("bronze_recentchange"))
    )))
    valid = parsed.filter(F.col("reject_reason").isNull())
    too_late = T.lateness_seconds() > s["late_threshold_seconds"]

    silver = (
        valid.filter(~too_late)
        .withWatermark("event_time", s["dedup_watermark"])
        .dropDuplicatesWithinWatermark(["event_id"])
        .select(*T.SILVER_COLUMNS)
    )
    late = valid.filter(too_late).select(*T.SILVER_COLUMNS, T.lateness_seconds().alias("lateness_s"))
    quarantine = (
        parsed.filter(F.col("reject_reason").isNotNull())
        .select("reject_reason", "raw_value", "kafka_partition", "kafka_offset", "ingest_time")
        .withColumn("ingest_date", F.to_date("ingest_time"))
    )

    return [
        _write(silver, "silver_recentchange", "silver_recentchange", "event_date"),
        _write(late, "silver_late_events", "silver_late_events", "event_date"),
        _write(quarantine, "quarantine_recentchange", "quarantine_recentchange", "ingest_date"),
    ]


def start_gold(spark: SparkSession) -> list[StreamingQuery]:
    """Windowed aggregates. Append mode + watermark: each window is written once, after the
    watermark passes its end, so gold rows are final and never updated in place."""
    s = settings()["streaming"]
    _wait_for_table(spark, table_path("silver_recentchange"))

    def silver_stream():
        return (
            spark.readStream.format("delta").load(table_path("silver_recentchange"))
            .withWatermark("event_time", s["gold_watermark"])
        )

    return [
        _write(T.edits_per_window(silver_stream(), s["window"]),
               "gold_edits_5min", "gold_edits_5min", "window_date"),
        _write(T.article_edits_hourly(silver_stream()),
               "gold_article_edits_hourly", "gold_article_edits_hourly", "window_date"),
    ]
