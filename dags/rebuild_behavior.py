"""행동 이벤트의 silver와 gold 구간을 bronze에서 다시 계산한다. 기본은 대조(verify)다.

정의만 둔다. 명령은 tidelake_batch.submit이 만든다.
로컬에서는 `airflow dags test`로만 실행한다(ADR-0011).
"""

import datetime as dt
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, Param

from tidelake_batch import submit

REPO = str(Path(__file__).resolve().parents[1])

with DAG(
    dag_id="rebuild_behavior",
    # 문자열 "@daily"는 Airflow 3에서 길이 0의 구간이 된다. 하루짜리 구간을 쓴다.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
    catchup=False,
    max_active_runs=1,
    # 대조 실패는 다시 해도 같다. 재시도하지 않는다(design).
    default_args={"retries": 0},
    params={"mode": Param("verify", enum=["verify", "replace"])},
    tags=["batch"],
) as dag:
    silver = BashOperator(
        task_id="rebuild_silver", bash_command=submit.rebuild("rebuild_silver"), cwd=REPO
    )
    gold = BashOperator(
        task_id="rebuild_gold", bash_command=submit.rebuild("rebuild_gold"), cwd=REPO
    )
    silver >> gold
