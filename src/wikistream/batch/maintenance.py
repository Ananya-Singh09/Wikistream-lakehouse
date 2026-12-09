"""Weekly table maintenance: compact small files, Z-order, vacuum.

    python -m wikistream.batch.maintenance

Streaming writes a few small files every 30 seconds per table - thousands a day.
Many small files make every query slower (more file opens, more metadata). OPTIMIZE
rewrites them into ~1 GB files; ZORDER co-locates rows with similar values in the
listed columns so Delta's per-file min/max stats let queries skip most files.
"""

from __future__ import annotations

import logging

from ..config import TABLES, settings, table_path
from ..spark import get_spark, is_delta_table

log = logging.getLogger("wikistream.maintenance")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    m = settings()["maintenance"]
    spark = get_spark("wikistream-maintenance")

    for name in TABLES:
        path = table_path(name)
        if not is_delta_table(spark, path):
            continue
        before = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["numFiles"]
        zcols = m["zorder"].get(name)
        sql = f"OPTIMIZE delta.`{path}`" + (f" ZORDER BY ({', '.join(zcols)})" if zcols else "")
        spark.sql(sql)
        spark.sql(f"VACUUM delta.`{path}` RETAIN {m['vacuum_retain_hours']} HOURS")
        after = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["numFiles"]
        log.info("%-28s files %6d -> %6d %s", name, before, after, f"(zorder {zcols})" if zcols else "")


if __name__ == "__main__":
    main()
