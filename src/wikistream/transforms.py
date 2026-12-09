"""DataFrame transformations shared by the streaming jobs and the batch reconcile job.

Keeping them as plain functions means the same logic runs on a stream or a batch
DataFrame, and the tests can exercise it on a tiny static DataFrame.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .schemas import RECENTCHANGE_SCHEMA

VALID_TYPES = ["edit", "new", "log", "categorize", "external"]

SILVER_COLUMNS = [
    "event_id", "event_time", "event_date", "change_type", "wiki", "server_name", "project_code",
    "namespace", "title", "title_key", "user", "is_bot", "is_minor", "length_old", "length_new",
    "revision_old", "revision_new", "comment", "kafka_partition", "kafka_offset", "ingest_time",
]


def parse_recentchange(bronze: DataFrame) -> DataFrame:
    """Bronze rows (raw Kafka value as string) -> typed columns + parse flag."""
    e = F.from_json(F.col("value"), RECENTCHANGE_SCHEMA)
    project = F.regexp_extract(F.col("e.server_name"), r"^([a-z0-9-]+)\.wikipedia\.org$", 1)

    return (
        bronze.select(F.col("value"), F.col("partition"), F.col("offset"), F.col("ingest_time"), e.alias("e"))
        .select(
            # from_json on broken JSON returns a struct of nulls, not null, so check validity
            # separately: json_object_keys is null unless the value is a valid JSON object.
            F.expr("json_object_keys(value)").isNotNull().alias("json_ok"),
            F.col("e.meta.id").alias("event_id"),
            # Prefer the change's own unix timestamp; fall back to meta.dt.
            F.coalesce(F.timestamp_seconds(F.col("e.timestamp")), F.to_timestamp(F.col("e.meta.dt")))
            .alias("event_time"),
            F.col("e.meta.domain").alias("domain"),
            F.col("e.type").alias("change_type"),
            F.col("e.wiki").alias("wiki"),
            F.col("e.server_name").alias("server_name"),
            F.when(project != "", project).alias("project_code"),   # "en" for en.wikipedia.org
            F.col("e.namespace").alias("namespace"),
            F.col("e.title").alias("title"),
            # Pageview dumps use underscores in titles; the stream uses spaces.
            F.regexp_replace(F.col("e.title"), " ", "_").alias("title_key"),
            F.col("e.user").alias("user"),
            F.col("e.bot").alias("is_bot"),
            F.col("e.minor").alias("is_minor"),
            F.col("e.length.old").alias("length_old"),
            F.col("e.length.new").alias("length_new"),
            F.col("e.revision.old").alias("revision_old"),
            F.col("e.revision.new").alias("revision_new"),
            F.col("e.comment").alias("comment"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("ingest_time"),
            F.col("value").alias("raw_value"),
        )
        .withColumn("event_date", F.to_date("event_time"))
    )


def drop_canary(df: DataFrame) -> DataFrame:
    return df.filter(F.coalesce(F.col("domain"), F.lit("")) != "canary")


def with_reject_reason(df: DataFrame) -> DataFrame:
    """reject_reason is null for good rows, otherwise the first rule the row breaks."""
    return df.withColumn(
        "reject_reason",
        F.when(~F.col("json_ok"), "unparseable_json")
        .when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("event_time").isNull(), "missing_event_time")
        .when(F.col("wiki").isNull(), "missing_wiki")
        .when(F.col("title").isNull(), "missing_title")
        .when(F.col("change_type").isNull() | ~F.col("change_type").isin(VALID_TYPES), "unknown_type"),
    )


def lateness_seconds() -> F.Column:
    """How late the event reached the lake, measured against its own event time."""
    return F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time")


def edits_per_window(df: DataFrame, window_duration: str = "5 minutes") -> DataFrame:
    """Activity per wiki per tumbling window."""
    w = F.window("event_time", window_duration)
    size_change = F.abs(F.coalesce(F.col("length_new"), F.lit(0)) - F.coalesce(F.col("length_old"), F.lit(0)))
    return (
        df.groupBy(w.alias("w"), F.col("wiki"))
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.sum(F.when(F.col("change_type") == "edit", 1).otherwise(0)).alias("edits"),
            F.sum(F.when(F.col("change_type") == "new", 1).otherwise(0)).alias("new_pages"),
            F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_events"),
            F.approx_count_distinct("user").alias("unique_editors"),
            F.sum(size_change).alias("bytes_changed"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "wiki", "events", "edits", "new_pages", "bot_events", "unique_editors", "bytes_changed",
            F.to_date(F.col("w.start")).alias("window_date"),
        )
    )


def article_edits_hourly(df: DataFrame) -> DataFrame:
    """Edits per Wikipedia article per hour - the stream side of the stream/batch join."""
    articles = df.filter(
        F.col("change_type").isin("edit", "new")
        & (F.col("namespace") == 0)
        & F.col("project_code").isNotNull()
    )
    w = F.window("event_time", "1 hour")
    return (
        articles.groupBy(w.alias("w"), F.col("wiki"), F.col("project_code"), F.col("title_key"))
        .agg(
            F.count(F.lit(1)).alias("edits"),
            F.approx_count_distinct("user").alias("editors"),
            F.sum(F.when(F.col("is_bot"), 1).otherwise(0)).alias("bot_edits"),
        )
        .select(
            F.col("w.start").alias("hour_start"),
            "wiki", "project_code", "title_key", "edits", "editors", "bot_edits",
            F.to_date(F.col("w.start")).alias("window_date"),
        )
    )
