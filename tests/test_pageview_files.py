import gzip
import io
from datetime import date

import pytest

from wikistream.batch import pageview_files as pf


def test_hour_url():
    url = pf.hour_url("https://dumps.wikimedia.org/other/pageviews", date(2026, 3, 7), 5)
    assert url == "https://dumps.wikimedia.org/other/pageviews/2026/2026-03/pageviews-20260307-050000.gz"


@pytest.mark.parametrize("line, expected", [
    ("en Cricket 42 0\n", ("en", "Cricket", 42)),
    ("en.m Virat_Kohli 7 0", ("en.m", "Virat_Kohli", 7)),
    ("en Cricket 42", ("en", "Cricket", 42)),
    ("en Cricket notanumber 0", None),
    ("en Cricket -1 0", None),
    ("garbage", None),
    ("", None),
])
def test_parse_line(line, expected):
    assert pf.parse_line(line) == expected


def test_hour_from_filename():
    assert pf.hour_from_filename("pageviews-20261201-13.filtered.gz") == ("20261201", 13)
    assert pf.hour_from_filename("nope.gz") is None


class FakeResponse:
    def __init__(self, status_code=200, body=b""):
        self.status_code = status_code
        self.raw = io.BytesIO(body)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.calls = 0

    def get(self, url, stream, timeout):
        self.calls += 1
        return self.response


def test_download_hour_filters_projects(tmp_path):
    body = gzip.compress(b"en Cricket 10 0\nde Kricket 5 0\nen.m Cricket 20 0\nfr Criquet 1 0\n")
    session = FakeSession(FakeResponse(body=body))
    out = tmp_path / "date=2026-12-01" / "pageviews-20261201-00.filtered.gz"

    kept, total = pf.download_hour(session, "http://x", out, {"en", "en.m"})
    assert (kept, total) == (2, 4)
    assert gzip.open(out, "rt").read() == "en Cricket 10 0\nen.m Cricket 20 0\n"

    # second call is a no-op: the file already exists
    assert pf.download_hour(session, "http://x", out, {"en"}) == (-1, -1)
    assert session.calls == 1


def test_download_hour_missing(tmp_path):
    session = FakeSession(FakeResponse(status_code=404))
    with pytest.raises(pf.MissingHour):
        pf.download_hour(session, "http://x", tmp_path / "x.gz", {"en"})
    assert not list(tmp_path.iterdir())  # no partial file left behind
