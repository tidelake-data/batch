"""재처리 잡 셋의 공통 흐름: 다시 계산한 행을 대상과 대조하고, 교체 모드면 덮어쓴다."""

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession

from tidelake_batch import tables
from tidelake_batch.model import DayRange, Mode
from tidelake_batch.quality import RunResult, differing_rows


@dataclass(frozen=True, slots=True)
class Target:
    table: tables.Table
    # 대상 구간. None이면 테이블 전체다(CDC의 현재 상태).
    days: DayRange | None
    compare_columns: tuple[str, ...]


def apply(
    spark: SparkSession,
    *,
    job: str,
    mode: Mode,
    target: Target,
    recomputed: DataFrame,
    input_rows: int,
    previous: int | None,
) -> RunResult:
    """previous는 잡이 읽기 전에 잡아 둔 대상의 스냅숏이다.

    교체는 그 뒤의 커밋을 거부한다(BATCH-R7).
    대조 모드는 쓰지 않는다(BATCH-R4). 대상은 previous 시점의 행과 비교한다.
    """
    existing = tables.read(spark, target.table, days=target.days, snapshot=previous)
    differing = differing_rows(recomputed, existing, target.compare_columns)
    output_rows = recomputed.count()
    if mode is Mode.REPLACE:
        tables.replace(spark, target.table, recomputed, days=target.days, validate_from=previous)
    return RunResult(
        job=job,
        mode=mode,
        table=target.table.qualified,
        input_rows=input_rows,
        output_rows=output_rows,
        differing=differing,
        previous_snapshot=previous,
    )
