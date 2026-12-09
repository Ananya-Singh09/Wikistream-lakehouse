"""Start the streaming pipeline.

    python -m wikistream.streaming.run                   # all layers in one Spark app
    python -m wikistream.streaming.run --layers bronze   # just one layer (e.g. for the kill/recover demo)
"""

from __future__ import annotations

import argparse
import logging
import time

from ..spark import get_spark
from .jobs import start_bronze, start_gold, start_silver

log = logging.getLogger("wikistream.streaming")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layers", default="bronze,silver,gold", help="comma-separated: bronze,silver,gold")
    args = parser.parse_args()
    layers = {x.strip() for x in args.layers.split(",") if x.strip()}

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    spark = get_spark("wikistream-streaming", kafka="bronze" in layers)

    queries = []
    if "bronze" in layers:
        queries.append(start_bronze(spark))
    if "silver" in layers:
        queries += start_silver(spark)
    if "gold" in layers:
        queries += start_gold(spark)
    log.info("Started: %s", ", ".join(q.name for q in queries))

    try:
        while any(q.isActive for q in queries):
            for q in queries:
                p = q.lastProgress
                if p:
                    log.info("%-26s batch=%-5s rows=%-6s %.0f rows/s", q.name, p["batchId"],
                             p["numInputRows"], p.get("processedRowsPerSecond") or 0)
            time.sleep(60)
        for q in queries:  # surface the error of a query that died
            if q.exception():
                raise q.exception()
    except KeyboardInterrupt:
        log.info("Stopping queries gracefully...")
        for q in queries:
            q.stop()


if __name__ == "__main__":
    main()
