"""Daily pageview batch: download -> load (Delta, partitioned by date) -> check -> cleanup.

    python -m wikistream.batch.pageviews download --date 2026-11-30
    python -m wikistream.batch.pageviews load     --date 2026-11-30
    python -m wikistream.batch.pageviews check    --date 2026-11-30
    python -m wikistream.batch.pageviews cleanup  --date 2026-11-30

Every step is idempotent, so Airflow can retry or backfill any day safely: download skips
hours it already has, and load overwrites exactly one date partition (replaceWhere).
"""

from __future__ import annotations

import argparse
import logging
import shutil
from datetime import date

from ..config import repo_path, settings, table_path
from .pageview_files import download_day

log = logging.getLogger("wikistream.pageviews")


def _day_dir(day: date):
    return repo_path(settings()["pageviews"]["download_dir"]) / f"date={day.isoformat()}"


def cmd_download(day: date) -> None:
    p = settings()["pageviews"]
    download_day(day, p["base_url"], p["projects"], repo_path(p["download_dir"]), settings()["producer"]["user_agent"])


def build_frames(spark, day: date, day_dir=None):
    """Return (hourly, rejected) DataFrames for one day of filtered dump files."""
    from pyspark.sql import functions as F

    files = f"{(day_dir or _day_dir(day)).as_posix()}/*.gz"
    raw = spark.read.text(files).select("value", F.col("_metadata.file_path").alias("file_path"))
    parts = F.split(F.col("value"), " ")
    hour = F.regexp_extract("file_path", r"pageviews-\d{8}-(\d{2})", 1)

    parsed = raw.select(
        "value", "file_path",
        F.size(parts).alias("n_fields"),
        parts.getItem(0).alias("project"),
        parts.getItem(1).alias("page_title"),
        F.expr("try_cast(split(value, ' ')[2] AS BIGINT)").alias("views"),
        hour.alias("hour"),
    )
    ok = (
        (F.col("n_fields") >= 3) & F.col("views").isNotNull() & (F.col("views") >= 0)
        & (F.coalesce(F.col("page_title"), F.lit("")) != "") & (F.col("hour") != "")
    )

    hourly = parsed.filter(ok).select(
        F.lit(day.isoformat()).cast("date").alias("view_date"),
        F.to_timestamp(F.concat(F.lit(day.isoformat() + " "), F.col("hour"), F.lit(":00:00"))).alias("view_hour"),
        "project",
        F.regexp_replace("project", r"\.m$", "").alias("lang"),
        F.col("project").endswith(".m").alias("is_mobile"),
        "page_title",
        "views",
    )
    rejected = parsed.filter(~ok).select(
        F.lit(day.isoformat()).cast("date").alias("view_date"),
        F.lit("malformed_line").alias("reject_reason"),
        F.col("value").alias("raw_line"),
        "file_path",
    )
    return hourly, rejected


def daily_from_hourly(hourly):
    from pyspark.sql import functions as F

    return hourly.groupBy("view_date", "lang", "page_title").agg(
        F.sum(F.when(~F.col("is_mobile"), F.col("views")).otherwise(0)).alias("desktop_views"),
        F.sum(F.when(F.col("is_mobile"), F.col("views")).otherwise(0)).alias("mobile_views"),
        F.sum("views").alias("views"),
    )


def cmd_load(day: date) -> None:
    from pyspark.sql import functions as F

    from ..spark import get_spark, write_partition

    spark = get_spark("wikistream-pageviews-load")
    hourly, rejected = build_frames(spark, day)
    d = day.isoformat()

    write_partition(hourly, table_path("silver_pageviews_hourly"), "view_date", d)
    write_partition(rejected, table_path("quarantine_pageviews"), "view_date", d)

    # Aggregate from the table we just wrote, not by re-reading the raw files.
    written = spark.read.format("delta").load(table_path("silver_pageviews_hourly")).where(F.col("view_date") == d)
    write_partition(daily_from_hourly(written), table_path("gold_pageviews_daily"), "view_date", d)
    log.info("Loaded pageviews for %s", d)


def cmd_check(day: date) -> None:
    from pyspark.sql import functions as F

    from ..spark import get_spark

    p = settings()["pageviews"]
    spark = get_spark("wikistream-pageviews-check")
    d = day.isoformat()
    hourly = spark.read.format("delta").load(table_path("silver_pageviews_hourly")).where(F.col("view_date") == d)
    stats = hourly.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("view_hour").alias("hours"),
        F.sum(F.when(F.col("views") < 0, 1).otherwise(0)).alias("negative"),
    ).first()
    rejects = spark.read.format("delta").load(table_path("quarantine_pageviews")).where(F.col("view_date") == d).count()
    reject_share = rejects / max(stats["rows"] + rejects, 1)

    problems = []
    if stats["hours"] != 24:
        problems.append(f"{stats['hours']} of 24 hours present")
    if stats["rows"] < p["min_rows_per_day"]:
        problems.append(f"only {stats['rows']} rows (min {p['min_rows_per_day']})")
    if stats["negative"]:
        problems.append(f"{stats['negative']} negative view counts")
    if reject_share > p["max_reject_share"]:
        problems.append(f"{reject_share:.2%} malformed lines")

    log.info("%s: rows=%d hours=%d rejects=%d (%.3f%%)", d, stats["rows"], stats["hours"], rejects, 100 * reject_share)
    if problems:
        raise SystemExit(f"Quality check failed for {d}: " + "; ".join(problems))


def cmd_cleanup(day: date) -> None:
    shutil.rmtree(_day_dir(day), ignore_errors=True)
    log.info("Removed raw files for %s", day)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=["download", "load", "check", "cleanup"])
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="YYYY-MM-DD (UTC)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    {"download": cmd_download, "load": cmd_load, "check": cmd_check, "cleanup": cmd_cleanup}[args.step](args.date)


if __name__ == "__main__":
    main()
