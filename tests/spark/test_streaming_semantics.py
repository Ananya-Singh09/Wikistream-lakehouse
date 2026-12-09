"""Runs the real transforms as a *stream* (file source -> memory sink) to prove:
  * duplicates arriving in different micro-batches are removed (dropDuplicatesWithinWatermark)
  * a window is only emitted once the watermark passes its end (append mode)
  * an event later than the watermark is excluded from the already-closed window
"""

from pyspark.sql import functions as F

from wikistream import transforms as T

from .helpers import BRONZE_SCHEMA, at, bronze_rows, event


def _append(spark, path, values):
    spark.createDataFrame(bronze_rows(values), BRONZE_SCHEMA).write.mode("append").parquet(path)


def test_dedup_across_microbatches(spark, tmp_path):
    src = str(tmp_path / "bronze")
    _append(spark, src, [event("dup", at(12, 1)), event("other", at(12, 2))])

    stream = T.with_reject_reason(T.parse_recentchange(spark.readStream.schema(BRONZE_SCHEMA).parquet(src)))
    deduped = (
        stream.filter(F.col("reject_reason").isNull())
        .withWatermark("event_time", "1 hour")
        .dropDuplicatesWithinWatermark(["event_id"])
        .select("event_id")
    )
    q = deduped.writeStream.format("memory").queryName("dedup_test").outputMode("append").start()
    try:
        q.processAllAvailable()
        _append(spark, src, [event("dup", at(12, 1))])  # the producer re-sent it after a restart
        q.processAllAvailable()
    finally:
        q.stop()

    ids = sorted(r.event_id for r in spark.table("dedup_test").collect())
    assert ids == ["dup", "other"]


def test_window_waits_for_watermark_and_drops_too_late(spark, tmp_path):
    src = str(tmp_path / "bronze")
    _append(spark, src, [event("a", at(12, 1)), event("b", at(12, 2))])

    stream = T.parse_recentchange(spark.readStream.schema(BRONZE_SCHEMA).parquet(src))
    windows = T.edits_per_window(stream.withWatermark("event_time", "10 minutes"), "5 minutes")
    q = windows.writeStream.format("memory").queryName("window_test").outputMode("append").start()
    try:
        q.processAllAvailable()
        assert spark.table("window_test").count() == 0  # 12:00-12:05 still open

        _append(spark, src, [event("c", at(12, 20))])   # watermark -> 12:10, closes 12:00-12:05
        q.processAllAvailable()
        _append(spark, src, [event("late", at(12, 3))])  # behind the watermark
        q.processAllAvailable()
    finally:
        q.stop()

    rows = {r.window_start.strftime("%H:%M"): r.events for r in spark.table("window_test").collect()}
    assert rows == {"12:00": 2}  # the late event was not added; 12:20 window still open
