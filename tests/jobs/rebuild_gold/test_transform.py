"""silver의 구간에서 gold 두 구간 테이블의 값을 계산한다(BATCH-R2). 규칙은 GOLD-R2, R3과 같다."""

import datetime as dt
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from tests.rows import at, event, events
from tidelake_batch.contract import GOLD_TABLES
from tidelake_batch.jobs.rebuild_gold.transform import behavior_counts, product_activity
from tidelake_batch.model import DayRange

DAYS = DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))
MINUTE_0 = at(3600)
MINUTE_1 = at(3660)
ROWS = [
    event("a", event_type="VIEW", occurred_at=at(3600), product_id="p1"),
    event("b", event_type="VIEW", occurred_at=at(3659.999), product_id="p1", platform="IOS"),
    event("c", event_type="CLICK", occurred_at=at(3610), product_id="p1"),
    event("d", event_type="ADD_TO_CART", occurred_at=at(3620), product_id="p1", quantity=3),
    event("e", event_type="REMOVE_FROM_CART", occurred_at=at(3630), product_id="p1", quantity=1),
    event("f", event_type="ADD_TO_CART", occurred_at=at(3660), product_id="p2", quantity=2),
    # 상품이 없는 행은 상품 테이블에 없다.
    event("g", event_type="VIEW", occurred_at=at(3661), product_id=None),
    # 스트리밍 잡이 격리를 넣기 전에 들어간 UNKNOWN은 건수와 상품의 event_count에만 센다(GOLD.md).
    event("h", event_type="UNKNOWN", occurred_at=at(3640), product_id="p1"),
    # 구간 밖
    event("i", event_type="VIEW", occurred_at=at(86400), product_id="p1"),
]


def rows_of(frame: DataFrame) -> list[dict[str, Any]]:
    return sorted((row.asDict() for row in frame.collect()), key=lambda row: sorted(row.items()))


def test_batch_r2_counts_events_per_window_type_and_platform(spark: SparkSession) -> None:
    """[BATCH-R2] 1분 구간, event_type, platform으로 묶은 건수(GOLD-R2)."""
    result = rows_of(behavior_counts(events(spark, ROWS), DAYS))

    assert result == rows_of(
        spark.createDataFrame(
            [
                (MINUTE_0, "ADD_TO_CART", "WEB", 1),
                (MINUTE_0, "CLICK", "WEB", 1),
                (MINUTE_0, "REMOVE_FROM_CART", "WEB", 1),
                (MINUTE_0, "UNKNOWN", "WEB", 1),
                (MINUTE_0, "VIEW", "IOS", 1),
                (MINUTE_0, "VIEW", "WEB", 1),
                (MINUTE_1, "ADD_TO_CART", "WEB", 1),
                (MINUTE_1, "VIEW", "WEB", 1),
            ],
            "window_start timestamp, event_type string, platform string, event_count bigint",
        )
    )


def test_batch_r2_sums_kinds_and_quantities_per_window_and_product(spark: SparkSession) -> None:
    """[BATCH-R2] 상품이 있는 이벤트를 1분 구간과 상품으로 묶은 종류별 건수와 수량(GOLD-R3)."""
    result = rows_of(product_activity(events(spark, ROWS), DAYS))

    assert result == rows_of(
        spark.createDataFrame(
            [
                (MINUTE_0, "p1", 2, 1, 1, 1, 3, 1, 6),
                (MINUTE_1, "p2", 0, 0, 1, 0, 2, 0, 1),
            ],
            "window_start timestamp, product_id string, view_count bigint, click_count bigint, "
            "add_to_cart_count bigint, remove_from_cart_count bigint, add_quantity bigint, "
            "remove_quantity bigint, event_count bigint",
        )
    )


def test_batch_r2_results_do_not_depend_on_input_order(spark: SparkSession) -> None:
    """[BATCH-R2] 입력 순서를 바꿔도 결과가 같다."""
    forward, backward = events(spark, ROWS), events(spark, list(reversed(ROWS)))

    assert rows_of(behavior_counts(forward, DAYS)) == rows_of(behavior_counts(backward, DAYS))
    assert rows_of(product_activity(forward, DAYS)) == rows_of(product_activity(backward, DAYS))


def test_batch_r2_columns_follow_the_contract_and_empty_input_gives_no_rows(
    spark: SparkSession,
) -> None:
    """[BATCH-R2] 컬럼은 계약의 순서와 같고, 빈 구간은 빈 결과다."""
    columns = {table.name: table.columns for table in GOLD_TABLES}
    empty = events(spark, [])

    counts, products = behavior_counts(empty, DAYS), product_activity(empty, DAYS)

    assert tuple(counts.columns) == columns["gold.behavior_counts_1m"]
    assert tuple(products.columns) == columns["gold.product_activity_1m"]
    assert counts.count() == 0
    assert products.count() == 0
