# Runbook

## Daily operation

| Component | Where it runs | Start | Stop |
|---|---|---|---|
| Redpanda, Console, Airflow | Docker | `docker compose up -d` | `docker compose down` (data kept in volumes) |
| Producer | your terminal | `python -m wikistream.producer.main` | Ctrl+C (flushes, saves Last-Event-ID) |
| Streaming job | your terminal | `python -m wikistream.streaming.run` | Ctrl+C (stops queries cleanly) |
| Daily batch | Airflow `wiki_daily`, 06:00 UTC | automatic | pause the DAG in the UI |
| Maintenance | Airflow `lake_maintenance`, Sun 03:30 UTC | automatic | pause the DAG |

## Rerun a failed day

Every task is idempotent, so just clear it:

1. Airflow UI → `wiki_daily` → the failed run → click the failed task → **Clear** (with
   "Downstream" ticked).
2. Or from the CLI, for a single step:
   ```bash
   docker compose exec airflow bash -c "cd /opt/project && python -m wikistream.batch.pageviews load --date 2026-11-30"
   ```
3. If `check_pageviews` failed, read its log first. A quality failure needs a human:
   - `N of 24 hours present` → a dump hour was missing or failed to download. Check
     https://dumps.wikimedia.org/other/pageviews/ and re-run `download_pageviews`.
   - `only N rows` → was `projects` changed in settings? Is the day partially published?

## Backfill months of pageviews

```bash
docker compose exec airflow airflow backfill create --dag-id wiki_daily \
    --from-date 2026-09-02 --to-date 2026-12-01
```
Each run processes its logical date minus one day. `max_active_runs=2` keeps it polite to
Wikimedia's servers. Expect roughly 1.5 GB of download per day of dumps (before filtering).

## Kill-and-recover demo (record this for the video)

1. Start the producer and `python -m wikistream.streaming.run`, and let it run for 5 minutes.
2. Kill the streaming job hard mid-batch: `kill -9 <pid>` (not Ctrl+C).
3. Wait 2 minutes (the producer keeps writing to Kafka).
4. Restart `python -m wikistream.streaming.run`. It resumes from the checkpoint and catches up.
5. Kill and restart the **producer** too. It resumes from `Last-Event-ID`, and some events are
   re-sent.
6. Stop everything and run `python scripts/check_stream_integrity.py` → expect
   `PASS - exactly-once held`: no duplicate or missing offsets in bronze, no duplicate
   event IDs in silver.

## When things break

| Symptom | Likely cause | Fix |
|---|---|---|
| Producer gets HTTP 403 | Missing or generic User-Agent | Set `producer.user_agent` in settings with your URL + email |
| Producer `Delivery failed` | Redpanda down | `docker compose up -d redpanda`; the producer resends from its last checkpoint automatically |
| Bronze query fails with `failOnDataLoss` | Kafka deleted offsets we never read (job off for > 7 days) | Accept the gap: set `fail_on_data_loss: false` once, restart, set it back. Note the gap in the README |
| Silver/gold job waits forever "for table to be created" | Upstream layer has no data yet | Start bronze first; make sure the producer is sending |
| Need to change silver logic and reprocess | Bug fix | Stop streaming, delete `silver/*`, `gold/*` and their `_checkpoints/*`, restart. Everything rebuilds from bronze |
| Queries getting slower | Small files | Run `python -m wikistream.batch.maintenance` |
| `dbt build` freshness warning | Stream stopped > 2 h ago | Restart producer/streaming |

## Cost

Fill this in from **Azure Portal → Cost Management → Cost analysis** after a week of running.
Don't guess: measured numbers are the point.

| Item | What drives it | Measured per day |
|---|---|---|
| ADLS storage (hot) | GB stored; pageviews dominate | ₹ / $ … |
| ADLS write operations | streaming commits every 30 s × tables, + daily batch | … |
| ADLS read operations | dbt runs, benchmarks | … |
| Egress | uploads to Azure are free; every read from ADLS back to your laptop (streaming reads, dbt, benchmarks) is internet egress. Azure includes a free monthly allowance, so check current pricing | … |
| Compute | your laptop (free) | 0 |

Levers: a longer trigger (fewer commits), fewer pageview projects, the bronze→cool tier
lifecycle rule (`infra/lifecycle-policy.json`), and `az group delete` when done.
