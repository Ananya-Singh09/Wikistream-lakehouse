"""Spark schema for the Wikimedia `mediawiki.recentchange` event (only the fields we use).

Declaring the schema instead of inferring it means a new or renamed field upstream can't
silently change our table's types; unknown fields are ignored by from_json.
"""

from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

RECENTCHANGE_SCHEMA = StructType([
    StructField("meta", StructType([
        StructField("id", StringType()),       # unique per event - our dedup key
        StructField("dt", StringType()),       # ISO-8601 event time
        StructField("domain", StringType()),   # e.g. en.wikipedia.org, or "canary"
        StructField("stream", StringType()),
    ])),
    StructField("id", LongType()),             # recent-changes id (not unique across wikis)
    StructField("type", StringType()),         # edit | new | log | categorize | external
    StructField("namespace", LongType()),      # 0 = article
    StructField("title", StringType()),
    StructField("comment", StringType()),
    StructField("timestamp", LongType()),      # unix seconds of the change
    StructField("user", StringType()),
    StructField("bot", BooleanType()),
    StructField("minor", BooleanType()),
    StructField("length", StructType([StructField("old", LongType()), StructField("new", LongType())])),
    StructField("revision", StructType([StructField("old", LongType()), StructField("new", LongType())])),
    StructField("server_name", StringType()),  # e.g. en.wikipedia.org
    StructField("wiki", StringType()),         # e.g. enwiki
])
