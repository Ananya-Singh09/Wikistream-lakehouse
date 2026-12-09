import json
from datetime import datetime, timezone

BRONZE_SCHEMA = "value string, partition int, offset long, ingest_time timestamp"


def event(event_id: str, ts: datetime, title: str = "Cricket", user: str = "alice", **overrides) -> str:
    e = {
        "meta": {"id": event_id, "dt": ts.isoformat().replace("+00:00", "Z"), "domain": "en.wikipedia.org"},
        "type": "edit", "namespace": 0, "title": title, "timestamp": int(ts.timestamp()),
        "user": user, "bot": False, "minor": False, "length": {"old": 100, "new": 150},
        "revision": {"old": 1, "new": 2}, "server_name": "en.wikipedia.org", "wiki": "enwiki",
    }
    e.update(overrides)
    return json.dumps(e)


def at(hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime(2026, 12, 1, hh, mm, ss, tzinfo=timezone.utc)


def bronze_rows(values, ingest_time=None):
    ingest_time = ingest_time or datetime(2026, 12, 1, 12, 30, tzinfo=timezone.utc)
    return [(v, 0, i, ingest_time) for i, v in enumerate(values)]
