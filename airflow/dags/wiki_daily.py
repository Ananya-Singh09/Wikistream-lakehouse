"""Daily batch DAG.

Runs at 06:00 UTC and processes the *previous* UTC day, because a day's last hourly
pageview dump is only published after midnight.

  pageviews:  download -> load -> check -> cleanup
  stream:     reconcile yesterday's gold windows (late events)
  then:       dbt build (models + tests)

Backfill a range (each run processes logical date - 1 day):
  airflow backfill create --dag-id wiki_daily --from-date 2026-09-02 --to-date 2026-12-01
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

TARGET_DAY = "{{ macros.ds_add(ds, -1) }}"
RUN = "cd /opt/project && python -m "


@dag(
    dag_id="wiki_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    catchup=False,            # backfills are explicit (see docstring), never accidental
    max_active_runs=2,        # be polite to dumps.wikimedia.org and to the laptop
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["wikistream", "batch"],
)
def wiki_daily():
    download = BashOperator(
        task_id="download_pageviews",
        bash_command=RUN + f"wikistream.batch.pageviews download --date {TARGET_DAY}",
        execution_timeout=timedelta(hours=2),
    )
    load = BashOperator(
        task_id="load_pageviews_delta",
        bash_command=RUN + f"wikistream.batch.pageviews load --date {TARGET_DAY}",
        execution_timeout=timedelta(hours=1),
    )
    check = BashOperator(
        task_id="check_pageviews",
        bash_command=RUN + f"wikistream.batch.pageviews check --date {TARGET_DAY}",
        retries=0,  # a failed quality check needs a human, not a retry
    )
    cleanup = BashOperator(
        task_id="cleanup_raw_files",
        bash_command=RUN + f"wikistream.batch.pageviews cleanup --date {TARGET_DAY}",
    )
    reconcile = BashOperator(
        task_id="reconcile_stream_gold",
        bash_command=RUN + f"wikistream.batch.reconcile --date {TARGET_DAY}",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/project/dbt && /opt/dbt-venv/bin/dbt build --profiles-dir . --target ${DBT_TARGET:-local}"
        ),
        trigger_rule="all_done",  # still build the stream marts if the pageview branch failed
    )

    download >> load >> check >> cleanup
    [check, reconcile] >> dbt_build


wiki_daily()
