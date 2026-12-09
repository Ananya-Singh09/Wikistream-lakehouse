"""Build a small fake lake (Parquet) by running synthetic data through the real transforms.

    python scripts/make_fixtures.py --out /tmp/fixture_lake
    cd dbt && LAKE_ROOT=/tmp/fixture_lake LAKE_FORMAT=parquet dbt build --profiles-dir .

Used by CI to test dbt end-to-end without Kafka, Delta jars or Azure. The synthetic
events are shaped like real recentchange events and include each spike pattern the
mart is meant to detect.
"""

from __future__ import annotations

import argparse
import gzip
import json
import random
import shutil
import tempfile
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from wikistream import transforms as T
from wikistream.batch.pageviews import build_frames, daily_from_hourly

END_HOUR = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)

# title -> (edits in the last hour, number of distinct editors, usual daily views)
SPIKES = {
    "Edit_war_example": (12, 2, 5_000),
    "Breaking_news_example": (25, 12, 50_000),
    "Quiet_page_example": (7, 4, 20),
    "Busy_article_example": (8, 4, 30_000),
}
BACKGROUND = [f"Background_article_{i}" for i in range(40)]


def make_event(title: str, user: str, ts: datetime, bot: bool = False, wiki: str = "enwiki") -> dict:
    return {
        "meta": {"id": str(uuid.uuid4()), "dt": ts.isoformat().replace("+00:00", "Z"),
                 "domain": "en.wikipedia.org", "stream": "mediawiki.recentchange"},
        "type": "edit", "namespace": 0, "title": title.replace("_", " "), "comment": "fixture",
        "timestamp": int(ts.timestamp()), "user": user, "bot": bot, "minor": False,
        "length": {"old": 1000, "new": 1000 + random.randint(-200, 400)},
        "revision": {"old": 1, "new": 2}, "server_name": "en.wikipedia.org", "wiki": wiki,
    }


def synthetic_events() -> list[dict]:
    random.seed(7)
    events = []
    start = END_HOUR - timedelta(hours=30)
    for _ in range(1500):  # background noise over 30 hours
        ts = start + timedelta(seconds=random.randint(0, 30 * 3600))
        events.append(make_event(random.choice(BACKGROUND), f"user{random.randint(1, 300)}", ts,
                                 bot=random.random() < 0.2))
    for title, (edits, editors, _) in SPIKES.items():
        for i in range(edits):
            ts = END_HOUR + timedelta(minutes=random.randint(0, 55))
            events.append(make_event(title, f"{title}_editor{i % editors}", ts))
    # A duplicate and a broken record, as the real stream occasionally has.
    events.append(dict(events[0]))
    return events


def bronze_frame(spark: SparkSession, events: list[dict]):
    rows = [(json.dumps(e), i % 3, i, datetime.now(timezone.utc)) for i, e in enumerate(events)]
    rows.append(("{not json", 0, len(rows), datetime.now(timezone.utc)))
    return spark.createDataFrame(rows, "value string, partition int, offset long, ingest_time timestamp")


def write_dumps(folder: Path) -> list[date]:
    """28 days of fake filtered pageview dump files (1 hour per day keeps it small)."""
    days = [END_HOUR.date() - timedelta(days=d) for d in range(1, 29)]
    for day in days:
        day_dir = folder / f"date={day}"
        day_dir.mkdir(parents=True, exist_ok=True)
        with gzip.open(day_dir / f"pageviews-{day:%Y%m%d}-00.filtered.gz", "wt", encoding="utf-8") as f:
            for title, (_, _, views) in SPIKES.items():
                f.write(f"en {title} {int(views * 0.4)} 0\n")
                f.write(f"en.m {title} {int(views * 0.6)} 0\n")
            for title in BACKGROUND:
                f.write(f"en {title} {random.randint(100, 5000)} 0\n")
            f.write("en Main_Page 900000 0\n")
            f.write("garbage-line\n")
    return days


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    out = Path(args.out)
    shutil.rmtree(out, ignore_errors=True)

    spark = SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.shuffle.partitions", "4").getOrCreate()

    parsed = T.with_reject_reason(T.drop_canary(T.parse_recentchange(bronze_frame(spark, synthetic_events()))))
    silver = parsed.filter(F.col("reject_reason").isNull()).dropDuplicates(["event_id"]).select(*T.SILVER_COLUMNS)
    T.edits_per_window(silver).write.partitionBy("window_date").parquet(str(out / "gold/edits_5min"))
    T.article_edits_hourly(silver).write.partitionBy("window_date").parquet(str(out / "gold/article_edits_hourly"))

    with tempfile.TemporaryDirectory() as tmp:
        for day in write_dumps(Path(tmp)):
            hourly, _ = build_frames(spark, day, day_dir=Path(tmp) / f"date={day}")
            daily_from_hourly(hourly).write.mode("append").partitionBy("view_date") \
                .parquet(str(out / "gold/pageviews_daily"))

    print(f"Fixture lake written to {out}")
    spark.stop()


if __name__ == "__main__":
    main()
