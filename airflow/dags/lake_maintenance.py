"""Weekly Delta maintenance: OPTIMIZE (compaction + Z-order) and VACUUM."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(
    dag_id="lake_maintenance",
    schedule="30 3 * * 0",   # Sundays 03:30 UTC, well away from the 06:00 daily batch
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=15)},
    tags=["wikistream", "maintenance"],
)
def lake_maintenance():
    BashOperator(
        task_id="optimize_and_vacuum",
        bash_command="cd /opt/project && python -m wikistream.batch.maintenance",
        execution_timeout=timedelta(hours=3),
    )


lake_maintenance()
