"""Time a few representative queries so you can show before/after numbers for optimisation.

    python scripts/benchmark.py --label before-optimize
    python -m wikistream.batch.maintenance
    python scripts/benchmark.py --label after-optimize

Results are appended to docs/benchmarks.csv. Run each label on the same data.
"""

from __future__ import annotations

import argparse
import csv
import statistics
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from wikistream.config import ROOT, table_path
from wikistream.spark import get_spark


def timed(spark, sql: str, runs: int) -> float:
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        spark.sql(sql).collect()
        times.append(time.perf_counter() - start)
    return statistics.median(times)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--title", default="India", help="article to look up")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    spark = get_spark("wikistream-benchmark")
    hourly = table_path("silver_pageviews_hourly")
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{hourly}`").first()
    bounds = spark.read.format("delta").load(hourly).agg(F.min("view_date"), F.max("view_date")).first()
    last_day, first_day = bounds[1], bounds[0]

    queries = {
        # Partition pruning: only one date folder is read.
        "top20_one_day": f"""
            SELECT page_title, SUM(views) AS v FROM delta.`{hourly}`
            WHERE view_date = '{last_day}' AND lang = 'en'
            GROUP BY page_title ORDER BY v DESC LIMIT 20""",
        # Z-order on (lang, page_title) lets Delta skip files whose min/max can't contain the title.
        "one_article_all_days": f"""
            SELECT view_date, SUM(views) FROM delta.`{hourly}`
            WHERE lang = 'en' AND page_title = '{args.title}'
            GROUP BY view_date""",
        # Full scan baseline: no filter can prune anything.
        "total_views_all_days": f"SELECT SUM(views) FROM delta.`{hourly}`",
    }

    out = ROOT / "docs" / "benchmarks.csv"
    new_file = not out.exists()
    with open(out, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["run_at", "label", "query", "median_seconds", "num_files", "size_gb", "days"])
        for name, sql in queries.items():
            secs = timed(spark, sql, args.runs)
            days = (last_day - first_day).days + 1
            row = [datetime.now(timezone.utc).isoformat(timespec="seconds"), args.label, name, f"{secs:.2f}",
                   detail["numFiles"], f"{detail['sizeInBytes'] / 1e9:.2f}", days]
            writer.writerow(row)
            print(f"{name:<24} {secs:7.2f}s   files={detail['numFiles']}  days={days}")
    print(f"Appended to {out}")


if __name__ == "__main__":
    main()
