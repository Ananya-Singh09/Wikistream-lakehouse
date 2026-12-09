import json

from pyspark.sql import functions as F

from wikistream import transforms as T

from .helpers import BRONZE_SCHEMA, at, bronze_rows, event


def _parsed(spark, values, ingest_time=None):
    df = spark.createDataFrame(bronze_rows(values, ingest_time), BRONZE_SCHEMA)
    return T.with_reject_reason(T.drop_canary(T.parse_recentchange(df)))


def test_parse_valid_event(spark):
    row = _parsed(spark, [event("a", at(12, 1), title="Virat Kohli")]).first()
    assert row.reject_reason is None
    assert row.event_id == "a"
    assert row.project_code == "en"
    assert row.title_key == "Virat_Kohli"
    assert str(row.event_time) == "2026-12-01 12:01:00"
    assert str(row.event_date) == "2026-12-01"


def test_reject_reasons(spark):
    no_id = json.loads(event("x", at(12, 1)))
    no_id["meta"].pop("id")
    weird_type = event("y", at(12, 1), type="something")
    no_type = json.loads(event("z", at(12, 1)))
    no_type.pop("type")
    rows = _parsed(spark, ["{broken", json.dumps(no_id), weird_type, json.dumps(no_type)]).collect()
    assert sorted(r.reject_reason for r in rows) == [
        "missing_event_id", "unknown_type", "unknown_type", "unparseable_json",
    ]


def test_canary_events_dropped(spark):
    canary = json.loads(event("c", at(12, 1)))
    canary["meta"]["domain"] = "canary"
    assert _parsed(spark, [json.dumps(canary), event("a", at(12, 1))]).count() == 1


def test_non_wikipedia_has_no_project_code(spark):
    row = _parsed(spark, [event("a", at(12, 1), server_name="www.wikidata.org", wiki="wikidatawiki")]).first()
    assert row.project_code is None


def test_lateness(spark):
    df = _parsed(spark, [event("a", at(10, 0))])  # ingested at 12:30 -> 2.5 h late
    assert df.select(T.lateness_seconds().alias("s")).first().s == 9000


def test_edits_per_window(spark):
    values = [
        event("1", at(12, 1), user="alice"),
        event("2", at(12, 3), user="bob", bot=True),
        event("3", at(12, 4), user="alice", type="new"),
        event("4", at(12, 7), user="carol"),
    ]
    out = {r.window_start.strftime("%H:%M"): r for r in T.edits_per_window(_parsed(spark, values)).collect()}
    assert set(out) == {"12:00", "12:05"}
    w = out["12:00"]
    assert (w.events, w.edits, w.new_pages, w.bot_events, w.unique_editors) == (3, 2, 1, 1, 2)
    assert w.bytes_changed == 150


def test_article_hourly_only_counts_articles(spark):
    values = [
        event("1", at(12, 1), title="Cricket"),
        event("2", at(12, 10), title="Cricket", user="bob"),
        event("3", at(12, 20), title="Talk:Cricket", namespace=1),        # talk page
        event("4", at(12, 30), title="Cricket", type="log"),              # not an edit
        event("5", at(12, 40), title="Q42", server_name="www.wikidata.org", wiki="wikidatawiki"),
    ]
    rows = T.article_edits_hourly(_parsed(spark, values)).collect()
    assert len(rows) == 1
    assert (rows[0].title_key, rows[0].edits, rows[0].editors) == ("Cricket", 2, 2)


def test_silver_columns_exist(spark):
    df = _parsed(spark, [event("a", at(12, 1))])
    assert df.select(*T.SILVER_COLUMNS).filter(F.col("event_id") == "a").count() == 1
