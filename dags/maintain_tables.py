"""테이블마다 컴팩션 뒤 스냅숏 만료.

테이블 사이는 한 줄로 이어 S3 게이트웨이에 부하를 겹치지 않는다.

정의만 둔다. 명령은 tidelake_batch.submit이 만든다.
"""

import datetime as dt
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, chain

from tidelake_batch import submit
from tidelake_batch.tables import MAINTAINED

REPO = str(Path(__file__).resolve().parents[1])

with DAG(
    dag_id="maintain_tables",
    # 데이터 구간의 끝이 컴팩션과 만료의 기준이다. 하루짜리 구간을 쓴다(rebuild_behavior와 같다).
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
    catchup=False,
    max_active_runs=1,
    # Flink 커밋과 겹쳐 재시도를 다 쓴 경우에 다시 돈다(design "장애 시 동작").
    default_args={"retries": 2, "retry_delay": dt.timedelta(seconds=60)},
    tags=["batch"],
) as dag:
    tasks = []
    for table in MAINTAINED:
        name = f"{table.namespace}_{table.name}"
        tasks += [
            BashOperator(
                task_id=f"compact_{name}", bash_command=submit.compact(table.qualified), cwd=REPO
            ),
            BashOperator(
                task_id=f"expire_{name}", bash_command=submit.expire(table.qualified), cwd=REPO
            ),
        ]
    chain(*tasks)
