"""잡 이름과 인자에서 태스크가 실행할 명령을 만든다(BATCH-R17)."""

import pytest

from tidelake_batch import submit


def test_batch_r17_the_command_runs_the_job_module_with_the_interval() -> None:
    """[BATCH-R17] 명령은 잡의 모듈을 구간 인자와 함께 실행한다."""
    command = submit.command(
        "rebuild_silver", [("start", "2026-12-27"), ("end", "2026-12-28"), ("mode", "verify")]
    )

    assert command == (
        "uv run python -m tidelake_batch.jobs.rebuild_silver "
        "--start 2026-12-27 --end 2026-12-28 --mode verify"
    )


def test_batch_r17_airflow_templates_are_left_for_airflow_to_render() -> None:
    """[BATCH-R17] 데이터 구간은 Airflow가 채운다. 템플릿은 따옴표로 감싸지 않는다."""
    command = submit.rebuild("rebuild_gold")

    assert f"--start {submit.DATA_START} --end {submit.DATA_END}" in command
    assert f"--mode {submit.MODE}" in command


def test_batch_r17_literal_values_are_quoted_for_the_shell() -> None:
    """[BATCH-R17] 템플릿이 아닌 값은 셸에서 하나의 인자로 넘어간다."""
    command = submit.command("compact_table", [("table", "gold.a b; rm")])

    assert "--table 'gold.a b; rm'" in command


def test_maintenance_commands_keep_recent_snapshots_and_close_the_interval() -> None:
    """컴팩션은 구간의 끝 앞 파티션, 만료는 끝에서 7일 전과 최근 20개를 남긴다(design)."""
    assert f"--before {submit.DATA_END}" in submit.compact("silver.products")
    expire = submit.expire("silver.products")
    assert f"--older-than {submit.WEEK_BEFORE_END}" in expire
    assert "--retain-last 20" in expire
    assert f"merge_cdc --table products --mode {submit.MODE}" in submit.merge("products")


def test_unknown_jobs_are_rejected() -> None:
    with pytest.raises(submit.UnknownJobError):
        submit.command("drop_everything", [])
