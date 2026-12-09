"""Prove the stream lost nothing and counted nothing twice - run it after a kill/restart test.

    python scripts/check_stream_integrity.py

Bronze: every Kafka (partition, offset) should appear exactly once, with no gaps between
the first and last offset read. Silver: every event_id should appear exactly once.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from wikistream.config import table_path
from wikistream.spark import get_spark


def main() -> None:
    spark = get_spark("wikistream-integrity")
    bronze = spark.read.format("delta").load(table_path("bronze_recentchange"))

    per_partition = bronze.groupBy("partition").agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("offset").alias("distinct_offsets"),
        F.min("offset").alias("first_offset"),
        F.max("offset").alias("last_offset"),
    ).withColumn("duplicates", F.col("rows") - F.col("distinct_offsets")) \
     .withColumn("gaps", F.col("last_offset") - F.col("first_offset") + 1 - F.col("distinct_offsets")) \
     .orderBy("partition")

    print("\nBronze - one row per Kafka offset, no gaps:")
    per_partition.show(truncate=False)

    silver = spark.read.format("delta").load(table_path("silver_recentchange"))
    s = silver.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("event_id").alias("ids")).first()
    print(f"Silver: {s['rows']} rows, {s['ids']} distinct event_ids, duplicates = {s['rows'] - s['ids']}")

    bad = per_partition.filter((F.col("duplicates") != 0) | (F.col("gaps") != 0)).count()
    print("\nRESULT:", "PASS - exactly-once held" if bad == 0 and s["rows"] == s["ids"] else "FAIL - investigate")


if __name__ == "__main__":
    main()
