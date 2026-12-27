"""DAG 셋이 오류 없이 적재되고, 날짜 하나로 실행하면 그 날의 구간으로 잡을 부른다(BATCH-R17)."""

import datetime as dt
import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tidelake_batch.tables import MAINTAINED

DAGS = Path(__file__).resolve().parents[2] / "dags"
RUN_DAY = dt.datetime(2026, 12, 27, tzinfo=dt.UTC)


@pytest.fixture(scope="module")
def dagbag(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """레포의 dags/만 읽는 DagBag. Airflow의 홈은 임시 폴더다(SQLite 메타데이터를 만들지 않는다)."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("AIRFLOW_HOME", str(tmp_path_factory.mktemp("airflow")))
        patch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
        from airflow.dag_processing.dagbag import DagBag

        yield DagBag(dag_folder=str(DAGS))


def scheduled_interval(dag: Any, start: dt.datetime) -> tuple[dt.datetime, dt.datetime]:
    """start에 시작하는 실행에 Airflow의 시간표가 주는 데이터 구간(바로 앞 실행 다음의 구간)."""
    import pendulum
    from airflow.serialization.encoders import coerce_to_core_timetable
    from airflow.timetables.base import DataInterval, TimeRestriction

    timetable = coerce_to_core_timetable(dag.timetable)
    previous = DataInterval(
        start=pendulum.instance(start - dt.timedelta(days=1)), end=pendulum.instance(start)
    )
    info = timetable.next_dagrun_info(
        last_automated_data_interval=previous,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
    )
    assert info is not None
    return info.data_interval.start, info.data_interval.end


def rendered(dagbag: Any, dag_id: str, task_id: str) -> str:
    """데이터 구간이 2026-12-27에 시작하는 실행의 명령을 Airflow가 채우는 대로 채운다."""
    from airflow.sdk.execution_time import macros

    dag = dagbag.dags[dag_id]
    task = dag.get_task(task_id)
    start, end = scheduled_interval(dag, RUN_DAY)
    template = dag.get_template_env().from_string(task.bash_command)
    return str(
        template.render(
            data_interval_start=start,
            data_interval_end=end,
            params={"mode": "verify"},
            macros=macros,
        )
    )


def test_batch_r17_the_three_dags_load_without_errors_or_cycles(dagbag: Any) -> None:
    """[BATCH-R17] DAG 셋이 오류 없이 적재되고 순환이 없다."""
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"rebuild_behavior", "rebuild_cdc", "maintain_tables"}
    for dag_id in dagbag.dag_ids:
        dag = dagbag.dags[dag_id]
        # 순환이 있으면 위상 정렬이 끝나지 않고 예외가 난다.
        assert len(list(dag.topological_sort())) == len(dag.tasks)


def test_batch_r17_rebuild_tasks_run_with_the_day_of_the_run(dagbag: Any) -> None:
    """[BATCH-R17] 실행 날짜 2026-12-27의 명령에 --start 2026-12-27 --end 2026-12-28이 있다."""
    for task_id in ("rebuild_silver", "rebuild_gold"):
        command = rendered(dagbag, "rebuild_behavior", task_id)

        assert f"tidelake_batch.jobs.{task_id} --start 2026-12-27 --end 2026-12-28" in command
        assert command.endswith("--mode verify")


def test_batch_r17_dags_test_on_a_date_processes_the_day_that_ends_there(dagbag: Any) -> None:
    """[BATCH-R17] `airflow dags test <dag> 2026-12-28`은 [2026-12-27, 2026-12-28)을 처리한다.

    Airflow 3의 dags test는 날짜를 수동 실행 시각으로 보고 그 앞의 닫힌 구간을 고른다
    (infer_manual_data_interval). 런북과 e2e는 처리할 날의 다음 날을 넘긴다.
    """
    from airflow.serialization.encoders import coerce_to_core_timetable

    for dag_id in ("rebuild_behavior", "maintain_tables"):
        timetable = coerce_to_core_timetable(dagbag.dags[dag_id].timetable)
        interval = timetable.infer_manual_data_interval(run_after=RUN_DAY + dt.timedelta(days=1))

        assert (interval.start, interval.end) == (RUN_DAY, RUN_DAY + dt.timedelta(days=1))


def test_batch_r17_maintenance_closes_the_day_and_keeps_a_week(dagbag: Any) -> None:
    """[BATCH-R17] 컴팩션은 구간의 끝 앞, 만료는 구간의 끝에서 7일 전을 기준으로 한다."""
    compact = rendered(dagbag, "maintain_tables", "compact_gold_behavior_counts_1m")
    expire = rendered(dagbag, "maintain_tables", "expire_gold_behavior_counts_1m")

    assert "--table gold.behavior_counts_1m --before 2026-12-28" in compact
    assert "--older-than 2026-12-21 --retain-last 20" in expire


def test_batch_r14_maintenance_compacts_and_expires_the_category_table(dagbag: Any) -> None:
    """[BATCH-R14] maintain_tables가 gold.category_activity_1m도 컴팩션하고 스냅숏을 만료한다."""
    compact = rendered(dagbag, "maintain_tables", "compact_gold_category_activity_1m")
    expire = rendered(dagbag, "maintain_tables", "expire_gold_category_activity_1m")

    assert "--table gold.category_activity_1m --before 2026-12-28" in compact
    assert "--table gold.category_activity_1m --older-than 2026-12-21" in expire


def test_rebuild_runs_silver_before_gold_and_merges_each_source(dagbag: Any) -> None:
    behavior = dagbag.dags["rebuild_behavior"]
    cdc = dagbag.dags["rebuild_cdc"]

    assert behavior.get_task("rebuild_silver").downstream_task_ids == {"rebuild_gold"}
    assert {task.task_id for task in cdc.tasks} == {
        "merge_products",
        "merge_customers",
        "merge_orders",
    }
    assert "merge_cdc --table products --mode verify" in rendered(
        dagbag, "rebuild_cdc", "merge_products"
    )


def test_maintenance_runs_one_table_at_a_time(dagbag: Any) -> None:
    """테이블 사이를 한 줄로 이어 S3 게이트웨이에 부하를 겹치지 않는다(design)."""
    dag = dagbag.dags["maintain_tables"]
    order = [task.task_id for task in dag.topological_sort()]

    expected = []
    for table in MAINTAINED:
        name = f"{table.namespace}_{table.name}"
        expected += [f"compact_{name}", f"expire_{name}"]
    assert order == expected
    for upstream, downstream in itertools.pairwise(expected):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_every_dag_declares_catchup_concurrency_and_retries(dagbag: Any) -> None:
    """catchup, max_active_runs, 재시도 횟수와 간격을 DAG마다 정한다(batch.md)."""
    retries = {"rebuild_behavior": 0, "rebuild_cdc": 0, "maintain_tables": 2}
    for dag_id, count in retries.items():
        dag = dagbag.dags[dag_id]
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        for task in dag.tasks:
            assert task.retries == count
            if count:
                assert task.retry_delay == dt.timedelta(seconds=60)
