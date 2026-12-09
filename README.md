# WikiStream — real-time Wikipedia activity lakehouse

Every edit on every Wikipedia is published live by Wikimedia, at hundreds of events per
second. Wikimedia also publishes hourly pageview counts for every article, going back years.
WikiStream combines the two: a **streaming** pipeline for edits and a **batch** pipeline for
pageviews, landing in a **Delta Lake on Azure Data Lake Storage**. It answers questions like
*"Which articles are suddenly being edited far more than usual: an edit war, or breaking
news?"*

```mermaid
flowchart LR
    ES[Wikimedia EventStreams<br/>live edits, SSE] --> P[Python producer<br/>Last-Event-ID resume]
    P --> K[(Redpanda / Kafka<br/>wiki.recentchange)]
    K --> B[Bronze<br/>raw events]
    B --> S[Silver<br/>parsed, deduped]
    B -.bad records.-> Q[Quarantine]
    B -.too late.-> L[Late events]
    S --> G1[Gold<br/>edits per 5 min]
    S --> G2[Gold<br/>article edits per hour]
    D[Hourly pageview dumps] --> A{{Airflow<br/>daily + backfill}}
    A --> PV[Silver/Gold pageviews<br/>partitioned by date]
    A -. reconcile late events .-> G1
    G1 & G2 & PV --> DBT[dbt + tests<br/>DuckDB]
    DBT --> BI[Power BI]
    subgraph ADLS [Delta Lake on Azure Data Lake Storage Gen2]
      B
      S
      Q
      L
      G1
      G2
      PV
    end
```

## What it demonstrates

| Area | How |
|---|---|
| Streaming | Kafka → Spark Structured Streaming, 30-second micro-batches |
| Late data | 10-minute watermark on windows; events > 1 h late routed to a late table and folded back in by a daily batch reconcile |
| Exactly-once | Idempotent producer + checkpoints + Delta's transactional sink + dedup on event ID, proven by `scripts/check_stream_integrity.py` after a kill test |
| Data quality | Quarantine tables with reject reasons, pageview quality gate in Airflow, dbt tests |
| Batch at scale | Months of pageview dumps backfilled with Airflow; date partitions; idempotent `replaceWhere` loads |
| Optimisation | OPTIMIZE + Z-order + VACUUM, with measured before/after query times |
| Stream + batch join | `mart_edit_spikes`: last-hour edits vs 28-day usual pageviews |
| Cloud + ops | ADLS Gen2, lifecycle tiering, cost tracking, runbook, CI |

Design reasoning and interview Q&A: **[docs/design_decisions.md](docs/design_decisions.md)**.
Operations, failures and cost: **[docs/runbook.md](docs/runbook.md)**.

## Results

Fill in from your own runs. Measured numbers only.

| Metric | Value |
|---|---|
| Events streamed per day | … |
| Pageview rows loaded (total) | … over … days |
| Lake size | … GB |
| Query `one_article_all_days` before → after Z-order | … s → … s |
| Files in `pageviews_hourly` before → after OPTIMIZE | … → … |
| Kill-and-recover test | `check_stream_integrity.py`: PASS |
| Azure cost per day | ₹… |

## Stack

Python 3.11 · Redpanda (Kafka API) · Apache Spark 3.5 Structured Streaming · Delta Lake 3.3 ·
Azure Data Lake Storage Gen2 · Apache Airflow 3 · dbt (DuckDB) · Power BI · Docker · GitHub Actions

## Repository layout

```
src/wikistream/
  producer/        SSE client -> Kafka, with Last-Event-ID checkpointing
  streaming/       bronze / silver / gold streaming queries
  batch/           pageview download + load, reconcile, maintenance
  transforms.py    shared logic used by stream, batch and tests
airflow/dags/      wiki_daily (pageviews + reconcile + dbt), lake_maintenance
dbt/               staging + marts + tests, reading Delta via DuckDB
infra/             Azure setup script + lifecycle policy
scripts/           benchmark, integrity check, CI fixture builder
docs/              design decisions, runbook, benchmarks.csv
powerbi/           dashboard guide
```

## Setup

**Use Linux, macOS or WSL2 on Windows.** Spark on plain Windows needs extra Hadoop
binaries. Install Ubuntu from the Microsoft Store and do everything inside it.

Prerequisites: Docker Desktop (with WSL2 integration on Windows), Python 3.11, Java 17
(`sudo apt install openjdk-17-jdk`), Git, and the Azure CLI (week 2).

```bash
git clone https://github.com/Ananya-Singh09/wikistream-lakehouse.git
cd wikistream-lakehouse
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install -e .
cp .env.example .env              # set AIRFLOW_UID to the output of `id -u`
pytest -q                         # all tests should pass
```

`config/settings.yaml` → `producer.user_agent` identifies this project to Wikimedia
(it rejects requests without a descriptive User-Agent). Keep it if you fork the repo under another name.

### Week 1 — stream to a local lake

```bash
docker compose up -d redpanda topic-init console      # Kafka + UI at http://localhost:8080
python -m wikistream.producer.main                    # terminal 1: events flowing into Kafka
python -m wikistream.streaming.run                    # terminal 2: bronze -> silver -> gold
```
The first Spark start downloads the Delta, Kafka and Azure jars (a few minutes, then cached).
After ~15 minutes, look at the data:
```bash
python - <<'EOF'
from wikistream.spark import get_spark
from wikistream.config import table_path
s = get_spark("peek")
s.read.format("delta").load(table_path("gold_edits_5min")).orderBy("window_start", ascending=False).show(10)
EOF
```

### Week 2 — move the lake to Azure

```bash
az login
bash infra/azure_setup.sh          # prints the lines to paste into .env
```
Set `LAKE_ROOT`, `AZURE_STORAGE_*` and `DBT_TARGET=azure` in `.env`, then restart the
streaming job. Same code, new storage: only `LAKE_ROOT` changes. Do the kill-and-recover
test from the runbook and record the integrity check output.

### Week 3 — Airflow backfill and dbt

```bash
docker compose up -d --build airflow     # UI at http://localhost:8088
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated   # admin password
docker compose exec airflow airflow backfill create --dag-id wiki_daily --from-date 2026-09-02 --to-date 2026-12-01
```
Benchmark, optimise, benchmark again:
```bash
python scripts/benchmark.py --label before-optimize
python -m wikistream.batch.maintenance
python scripts/benchmark.py --label after-optimize
```
dbt by hand: `cd dbt && dbt build --profiles-dir . --target local` (or `azure`).

### Week 4 — dashboard and write-up

Follow [powerbi/README.md](powerbi/README.md), fill in the **Results** table above with
measured numbers, add screenshots, and record a 2-minute demo: architecture → live
Redpanda console → kill and recover → integrity PASS → edit-spike dashboard.

## Data sources and licence

- Edits: [Wikimedia EventStreams](https://stream.wikimedia.org/v2/stream/recentchange) (`mediawiki.recentchange`)
- Pageviews: [Wikimedia pageview dumps](https://dumps.wikimedia.org/other/pageviews/)

Wikimedia data is available under CC0 / CC BY-SA. Please follow Wikimedia's User-Agent
policy and keep download concurrency low.
