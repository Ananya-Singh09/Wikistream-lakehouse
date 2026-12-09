"""Download Wikimedia hourly pageview dumps and keep only the projects we care about.

Dump line format (space separated):  domain_code page_title count_views total_response_size
e.g.  "en Cricket 5321 0"   ("en" = English Wikipedia desktop, "en.m" = mobile)

Each hourly file holds every Wikimedia project. Filtering while streaming the download
cuts disk use by an order of magnitude before Spark ever sees the data.
"""

from __future__ import annotations

import gzip
import logging
import re
import time
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger("wikistream.pageviews")

FILE_HOUR = re.compile(r"pageviews-(\d{8})-(\d{2})")


class MissingHour(Exception):
    pass


def hour_url(base_url: str, day: date, hour: int) -> str:
    return f"{base_url}/{day:%Y}/{day:%Y-%m}/pageviews-{day:%Y%m%d}-{hour:02d}0000.gz"


def parse_line(line: str) -> tuple[str, str, int] | None:
    """(project, page_title, views) or None for a malformed line. Used by tests and docs;
    Spark does the same split at scale."""
    parts = line.rstrip("\n").split(" ")
    if len(parts) < 3 or not parts[0] or not parts[1]:
        return None
    try:
        views = int(parts[2])
    except ValueError:
        return None
    return (parts[0], parts[1], views) if views >= 0 else None


def hour_from_filename(name: str) -> tuple[str, int] | None:
    m = FILE_HOUR.search(name)
    return (m.group(1), int(m.group(2))) if m else None


def make_session(user_agent: str) -> requests.Session:
    session = requests.Session()
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = user_agent
    return session


def download_hour(session: requests.Session, url: str, out_path: Path, projects: set[str],
                  attempts: int = 3) -> tuple[int, int]:
    """Stream one hourly dump, keep matching lines, write a filtered .gz. Returns (kept, total)."""
    if out_path.exists():
        log.info("Already have %s", out_path.name)
        return -1, -1

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".part")
    for attempt in range(1, attempts + 1):
        kept = total = 0
        try:
            with session.get(url, stream=True, timeout=(10, 120)) as resp:
                if resp.status_code == 404:
                    raise MissingHour(url)
                resp.raise_for_status()
                resp.raw.decode_content = False
                with gzip.GzipFile(fileobj=resp.raw) as src, gzip.open(tmp, "wt", encoding="utf-8") as dst:
                    for raw in src:
                        total += 1
                        line = raw.decode("utf-8", errors="replace")
                        if line.split(" ", 1)[0] in projects:
                            dst.write(line)
                            kept += 1
            tmp.replace(out_path)  # only complete files ever get the final name
            return kept, total
        except (requests.RequestException, OSError, EOFError) as exc:
            tmp.unlink(missing_ok=True)
            if attempt == attempts:
                raise
            log.warning("Attempt %d for %s failed (%s), retrying", attempt, url, exc)
            time.sleep(10 * attempt)
    raise RuntimeError("unreachable")


def download_day(day: date, base_url: str, projects: list[str], dest: Path, user_agent: str) -> Path:
    """Download all 24 hours sequentially (Wikimedia asks dump users to keep connections low)."""
    day_dir = dest / f"date={day.isoformat()}"
    session = make_session(user_agent)
    wanted = set(projects)
    for hour in range(24):
        url = hour_url(base_url, day, hour)
        out = day_dir / f"pageviews-{day:%Y%m%d}-{hour:02d}.filtered.gz"
        kept, total = download_hour(session, url, out, wanted)
        if total >= 0:
            log.info("%s hour %02d: kept %d of %d lines", day, hour, kept, total)
    return day_dir
