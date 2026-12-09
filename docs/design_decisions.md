# Design decisions (and the interview questions they answer)

Each answer points to the code that implements it. Be able to explain every one of these
without notes before you put the project on your resume.

---

### What's your watermark set to, and why?

Two different watermarks, for two different jobs (`config/settings.yaml → streaming`):

| Where | Value | Trade-off |
|---|---|---|
| Silver dedup (`dropDuplicatesWithinWatermark`) | 1 hour | Spark remembers every event ID for an hour. Longer = catches later duplicates but more state in RocksDB. Producer re-sends after a crash arrive within seconds or minutes, so an hour is plenty. |
| Gold windows (`withWatermark` before `groupBy(window)`) | 10 minutes | A 5-minute window is written about 10 minutes after it ends. Longer = more complete windows but a slower dashboard. Wikimedia events usually arrive within seconds, so 10 minutes covers almost all of them. |

Code: `src/wikistream/streaming/jobs.py` (`start_silver`, `start_gold`).

### What happens to an event that arrives 2 hours late?

It is **not lost**, and it is never silently dropped:

1. The silver job computes `ingest_time - event_time`. Anything later than
   `late_threshold_seconds` (1 hour) goes to the **`silver/recentchange_late`** table instead
   of through the dedup operator, which would otherwise drop it.
2. It misses its 5-minute gold window, because that window closed 10 minutes after it ended.
3. Every morning the **reconcile** job (`src/wikistream/batch/reconcile.py`, run by Airflow)
   rebuilds yesterday's gold windows in batch from silver + late events, deduplicated exactly,
   and overwrites that day's partition. Yesterday's numbers end up exact.

So the stream gives fast, nearly-right numbers and the batch makes them right. Both use the
same functions in `transforms.py`, so the logic can't drift apart.

### How do you get exactly-once results?

End to end, it's **at-least-once delivery plus idempotent writes and dedup**:

- **Producer → Kafka:** idempotent producer (`enable.idempotence=True`, `acks=all`). The
  Wikimedia `Last-Event-ID` is saved only after `flush()` confirms everything before it is
  in Kafka. After a crash we resume from that ID, so nothing is lost, but a few events may be
  sent twice.
- **Kafka → bronze:** Spark's checkpoint records which offsets each micro-batch read, and the
  Delta sink commits a batch atomically with its batch ID. A restarted query re-runs an
  unfinished batch and Delta ignores a batch ID it has already committed. Result: each Kafka
  offset lands in bronze exactly once.
- **Bronze → silver:** the producer re-sends are removed by `dropDuplicatesWithinWatermark`
  on `meta.id`, Wikimedia's unique event ID.
- **Proof:** `scripts/check_stream_integrity.py` checks that every Kafka (partition, offset)
  appears exactly once in bronze with no gaps, and that every `event_id` appears once in
  silver. Run it after killing the job mid-batch (see `docs/runbook.md`).

### Why Delta Lake instead of plain Parquet?

- **ACID commits:** a crashed write leaves no half-written files visible to readers. The
  streaming sink's exactly-once guarantee depends on this.
- **`replaceWhere`:** re-running a day overwrites just that date partition atomically, so
  Airflow retries and backfills are idempotent (`spark.py → write_partition`).
- **Concurrent writers:** the stream appends to today while reconcile rewrites yesterday,
  in the same table.
- **Delta as a streaming source:** silver and gold read the table below them as a stream.
- **OPTIMIZE / ZORDER / VACUUM** for small-file compaction and data skipping.
- **Time travel:** if a bad job corrupts a table, `RESTORE` to the previous version.

### Why partition by date, and why Z-order?

- **Partition by date** (`view_date`, `event_date`, `window_date`): almost every query and
  every reprocessing job is scoped to a day, so Spark reads only that folder (partition
  pruning). Date has low cardinality, about 365 partitions a year. Partitioning by
  `page_title` would create millions of tiny folders.
- **Z-order by `(lang, page_title)`** inside each partition: "show me one article across 90
  days" can't use partition pruning, but Z-ordering keeps similar titles in the same files,
  so Delta's per-file min/max statistics let Spark skip most files.
- `scripts/benchmark.py` measures both. Record before/after numbers in `docs/benchmarks.csv`.

### Small files?

A 30-second trigger writes a few files per table per batch: thousands a day. The weekly
`lake_maintenance` DAG runs `OPTIMIZE` (compaction) + `ZORDER` and `VACUUM` (deletes files
older than 7 days that no table version still uses). Larger triggers are the other lever:
fewer, bigger files, but higher latency.

### Why keep bronze raw?

Bronze stores the Kafka value as an untouched string. If a parsing bug or a new upstream
field shows up, delete silver/gold and their checkpoints and replay from bronze. Kafka keeps
only 7 days; bronze keeps everything.

### Why quarantine instead of dropping bad records?

Dropped data is invisible; quarantined data is countable. `quarantine/recentchange` keeps the
raw value and a `reject_reason`. A spike in quarantine rows is an alert that upstream changed.

### Why `from_json` isn't enough to detect broken JSON

In Spark 3.5, `from_json` on malformed input returns a struct of nulls rather than null, so
`from_json(...) IS NULL` never fires. `transforms.py` checks `json_object_keys(value) IS NOT NULL`
instead. The unit test `test_reject_reasons` caught this.

### What if Kafka (Redpanda) goes down?

- **Producer:** `confluent-kafka` buffers up to 500k messages in memory and retries. If the
  broker stays down, deliveries fail, the producer raises `ResumeFromCheckpoint`, reconnects to
  Wikimedia from the last saved `Last-Event-ID` and re-sends, so nothing is lost (duplicates
  are removed in silver).
- **Spark:** the bronze query fails. Restart it after Kafka is back and it continues from its
  checkpointed offsets.
- **Data loss risk:** only if Kafka is down longer than EventStreams lets you resume.

### Why Redpanda instead of Apache Kafka?

Same Kafka API, so the producer and Spark connector are unchanged, but one container with no
ZooKeeper/KRaft setup. That's good for a laptop. In production I'd use Confluent Cloud, MSK or
Event Hubs (Kafka endpoint).

### Why Spark 3.5 + Delta 3.3 rather than Spark 4?

It's the most widely deployed and documented pairing (Databricks 14.3 and 15.4 LTS runtimes
are Spark 3.5). Upgrading means moving to Delta 4.x and Scala 2.13 artifacts. The code itself
uses no 3.5-only APIs except `dropDuplicatesWithinWatermark`, which also exists in 4.x.

### Why DuckDB for dbt instead of Databricks or Synapse?

It's free, runs anywhere (laptop, Airflow container, CI), and reads Delta tables directly with
its `delta` extension. The models are plain SQL that port to dbt-databricks with small
changes. CI runs the same models on Parquet fixtures (`LAKE_FORMAT=parquet`).

### Account key in `.env`? Is that OK?

For a personal project, yes, and the key never leaves `.env`. In production: a managed
identity or service principal with the *Storage Blob Data Contributor* role, scoped to one
container, plus Key Vault. Spark's ABFS driver supports OAuth with the `fs.azure.account.auth.type`
settings.

### Why is the dbt venv separate inside the Airflow image?

dbt-core and Airflow pin conflicting versions of shared libraries. A separate virtualenv
(`/opt/dbt-venv`) avoids dependency hell; the DAG calls that venv's `dbt` binary.
