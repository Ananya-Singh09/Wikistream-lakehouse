import gzip
from datetime import date

from wikistream.batch.pageviews import build_frames, daily_from_hourly


def test_build_frames_and_daily(spark, tmp_path):
    day = date(2026, 12, 1)
    day_dir = tmp_path / "date=2026-12-01"
    day_dir.mkdir()
    with gzip.open(day_dir / "pageviews-20261201-00.filtered.gz", "wt") as f:
        f.write("en Cricket 100 0\nen.m Cricket 300 0\nen India 50 0\nbroken\nen Bad notanumber 0\n")
    with gzip.open(day_dir / "pageviews-20261201-13.filtered.gz", "wt") as f:
        f.write("en Cricket 10 0\n")

    hourly, rejected = build_frames(spark, day, day_dir=day_dir)
    assert hourly.count() == 4
    assert rejected.count() == 2
    hours = sorted(r.view_hour.hour for r in hourly.select("view_hour").distinct().collect())
    assert hours == [0, 13]

    daily = {r.page_title: r for r in daily_from_hourly(hourly).collect()}
    assert (daily["Cricket"].desktop_views, daily["Cricket"].mobile_views, daily["Cricket"].views) == (110, 300, 410)
    assert daily["Cricket"].lang == "en"
