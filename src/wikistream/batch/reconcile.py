"""Rebuild one day of stream gold from silver + late events, in batch.

    python -m wikistream.batch.reconcile --date 2026-12-01

Why: gold windows close 10 minutes after they end (the watermark). An edit that reaches
us later than that is kept in silver or the late-events table but misses its window.
Once a day this job recomputes yesterday's windows from everything we received, so the
final numbers are exact. The streaming numbers are "fast and nearly right"; this makes
them "right". It uses the same functions as the stream, so the logic can't drift apart.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from .. import transforms as T
from ..config import table_path
from ..spark import get_spark, is_delta_table, write_partition

log = logging.getLogger("wikistream.reconcile")


def reconcile_day(spark, day: str) -> dict:
    frames = []
    for name in ("silver_recentchange", "silver_late_events"):
        path = table_path(name)
        if is_delta_table(spark, path):
            frames.append(
                spark.read.format("delta").load(path)
                .where(F.col("event_date") == F.lit(day).cast("date"))
                .select(*T.SILVER_COLUMNS)
            )
    if not frames:
        raise SystemExit("No silver data yet - run the streaming job first.")

    events = frames[0]
    for f in frames[1:]:
        events = events.unionByName(f)
    events = events.dropDuplicates(["event_id"]).cache()  # exact dedup: batch has the whole day

    windows = T.edits_per_window(events)
    hourly = T.article_edits_hourly(events)
    write_partition(windows, table_path("gold_edits_5min"), "window_date", day)
    write_partition(hourly, table_path("gold_article_edits_hourly"), "window_date", day)

    result = {"events": events.count(), "windows": windows.count(), "article_hours": hourly.count()}
    events.unpersist()
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD (UTC)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    spark = get_spark("wikistream-reconcile")
    log.info("Reconciled %s: %s", args.date, reconcile_day(spark, args.date))


if __name__ == "__main__":
    main()
