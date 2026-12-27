"""bronze의 구간에서 silver에 있어야 할 행을 계산한다(BATCH-R1). 판정은 SILVER.md의 표와 같다."""

import datetime as dt

from pyspark.sql import SparkSession

from tests.rows import at, event, events
from tidelake_batch.contract import EVENT_FIELDS
from tidelake_batch.jobs.rebuild_silver.transform import Limits, accepted_events
from tidelake_batch.model import DayRange

DAYS = DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))
LIMITS = Limits(future_tolerance_seconds=300, dedup_period_seconds=3600)


def ids(spark: SparkSession, rows: list[tuple[object, ...]]) -> list[str]:
    result = accepted_events(events(spark, rows), DAYS, LIMITS)
    return sorted(row.event_id for row in result.collect())


def test_batch_r1_keeps_valid_events_and_one_of_each_duplicate(spark: SparkSession) -> None:
    """[BATCH-R1] 정상 행은 남고, 같은 event_id는 Kafka 위치가 가장 이른 하나만 남는다."""
    rows = [
        # 늦게 도착한 사본을 먼저 넣어 입력 순서와 무관한지 본다.
        event("dup", offset=9, delay_seconds=30),
        event("ok", event_type="CLICK"),
        event("dup", offset=3, delay_seconds=1),
    ]

    result = accepted_events(events(spark, rows), DAYS, LIMITS).collect()

    assert sorted(row.event_id for row in result) == ["dup", "ok"]
    assert [row.kafka_offset for row in result if row.event_id == "dup"] == [3]


def test_batch_r1_excludes_every_quarantine_reason(spark: SparkSession) -> None:
    """[BATCH-R1] 사유 다섯 가운데 하나에 걸리는 행은 결과에 없다."""
    rows = [
        event("unknown-type", event_type="UNKNOWN"),
        event("missing-product", event_type="CLICK", product_id=None),
        event("invalid-quantity", event_type="ADD_TO_CART", quantity=0),
        event("no-quantity", event_type="REMOVE_FROM_CART", quantity=None),
        event("future", delay_seconds=-301),
        event("late", delay_seconds=3601),
        event("cart", event_type="ADD_TO_CART", quantity=2),
        # VIEW는 상품이 없어도 된다. platform의 UNKNOWN은 격리하지 않는다.
        event("view-without-product", product_id=None, platform="UNKNOWN"),
    ]

    assert ids(spark, rows) == ["cart", "view-without-product"]


def test_batch_r1_judges_the_boundaries_like_streaming(spark: SparkSession) -> None:
    """[BATCH-R1] 정확히 5분 미래, 정확히 1시간 늦은 행은 남는다(넘어야 격리)."""
    rows = [
        event("future-at-limit", delay_seconds=-300),
        event("late-at-limit", delay_seconds=3600),
        event("future-over", delay_seconds=-300.001),
        event("late-over", delay_seconds=3600.001),
    ]

    assert ids(spark, rows) == ["future-at-limit", "late-at-limit"]


def test_batch_r1_excludes_rows_outside_the_range(spark: SparkSession) -> None:
    """[BATCH-R1] 발생 시각이 구간 밖인 행은 결과에 없다. 끝은 포함하지 않는다."""
    rows = [
        event("first-moment", occurred_at=at(0)),
        event("day-before", occurred_at=at(-1)),
        event("next-day", occurred_at=at(86400)),
    ]

    assert ids(spark, rows) == ["first-moment"]


def test_batch_r1_empty_range_gives_an_empty_result_with_silver_columns(
    spark: SparkSession,
) -> None:
    """[BATCH-R1] 빈 구간은 빈 결과다. 컬럼은 silver와 같다."""
    result = accepted_events(events(spark, []), DAYS, LIMITS)

    assert result.count() == 0
    assert tuple(result.columns) == (
        *EVENT_FIELDS,
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
