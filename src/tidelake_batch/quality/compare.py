"""다시 계산한 행과 대상 테이블의 행을 비교한다(BATCH-R4)."""

from pyspark.sql import DataFrame


def differing_rows(recomputed: DataFrame, target: DataFrame, columns: tuple[str, ...]) -> int:
    """양방향 exceptAll로 한쪽에만 있는 행을 세어, 큰 쪽을 다른 행 수로 돌려준다.

    값이 바뀐 행 하나는 양쪽에 하나씩 나타난다. 두 수를 더하면 2가 되므로 큰 쪽을 쓴다(수용 기준
    "행 하나의 값을 바꾸면 differing=1"). 사본 수의 차이도 exceptAll이 센다.
    """
    left, right = recomputed.select(*columns), target.select(*columns)
    only_recomputed = left.exceptAll(right).count()
    only_target = right.exceptAll(left).count()
    return max(only_recomputed, only_target)
