"""재처리 잡의 결과 줄과 성공 여부(BATCH-R4). 결과 줄은 메인 레포의 e2e와 런북이 읽는다."""

from tidelake_batch.model import Mode
from tidelake_batch.quality import MaintenanceResult, RunResult


def result(mode: Mode, differing: int, previous: int | None = 42) -> RunResult:
    return RunResult(
        job="rebuild_silver",
        mode=mode,
        table="silver.behavior_events",
        input_rows=10,
        output_rows=8,
        differing=differing,
        previous_snapshot=previous,
    )


def test_batch_r4_verify_with_differences_fails() -> None:
    """[BATCH-R4] 대조에서 다른 행이 있으면 실패다."""
    assert not result(Mode.VERIFY, differing=1).ok
    assert result(Mode.VERIFY, differing=0).ok


def test_batch_r4_replace_succeeds_even_when_rows_differed() -> None:
    """[BATCH-R4] 교체는 다른 행을 고치는 일이라 차이가 있어도 성공이다."""
    assert result(Mode.REPLACE, differing=3).ok


def test_batch_r4_result_line_has_every_field() -> None:
    """[BATCH-R4] 결과 줄은 한 줄이고 다른 행 수와 교체 전 스냅숏을 가진다."""
    assert result(Mode.VERIFY, differing=1).line() == (
        "job=rebuild_silver mode=verify table=silver.behavior_events input=10 output=8 "
        "differing=1 previous_snapshot=42"
    )
    assert result(Mode.REPLACE, 0, previous=None).line().endswith("previous_snapshot=none")


def test_maintenance_result_line_lists_the_counts_in_order() -> None:
    maintenance = MaintenanceResult(
        job="rollback_table",
        table="silver.products",
        counts=(("previous_snapshot", None), ("current_snapshot", 7)),
    )

    assert maintenance.ok
    assert maintenance.line() == (
        "job=rollback_table table=silver.products previous_snapshot=none current_snapshot=7"
    )
