"""원천 테이블 셋의 silver를 CDC 변경 이력에서 다시 만든다. 기본은 대조(verify)다.

현재 상태라 구간이 없다. 정의만 둔다. 명령은 tidelake_batch.submit이 만든다.
"""

import datetime as dt
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, Param

from tidelake_batch import submit
from tidelake_batch.contract import CDC_SOURCES

REPO = str(Path(__file__).resolve().parents[1])

with DAG(
    dag_id="rebuild_cdc",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
    catchup=False,
    max_active_runs=1,
    # Spark 드라이버를 한 번에 하나만 띄운다(design "자원").
    max_active_tasks=1,
    default_args={"retries": 0},
    params={"mode": Param("verify", enum=["verify", "replace"])},
    tags=["batch"],
) as dag:
    for source in CDC_SOURCES:
        BashOperator(
            task_id=f"merge_{source.table}",
            bash_command=submit.merge(source.table),
            cwd=REPO,
        )
