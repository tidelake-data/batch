"""재처리 잡의 대조와 교체를 파일 기반 Iceberg 카탈로그에서 검증한다(BATCH-R4~R7)."""

import collections
import datetime as dt
from typing import Any

import pytest
from pyspark.sql import SparkSession

from tests.integration.conftest import Create, insert
from tests.jobs.merge_cdc.test_transform import BRONZE_SCHEMA, change
from tests.rows import at, event, events
from tidelake_batch import tables
from tidelake_batch.jobs.merge_cdc.config import MergeCdcConfig
from tidelake_batch.jobs.merge_cdc.job import run as merge_cdc
from tidelake_batch.jobs.rebuild_gold.config import RebuildGoldConfig
from tidelake_batch.jobs.rebuild_gold.job import run as rebuild_gold
from tidelake_batch.jobs.rebuild_silver.config import RebuildSilverConfig
from tidelake_batch.jobs.rebuild_silver.job import run as rebuild_silver
from tidelake_batch.jobs.rebuild_silver.transform import Limits
from tidelake_batch.model import DayRange, Mode

pytestmark = pytest.mark.integration

DAYS = DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))
LIMITS = Limits(future_tolerance_seconds=300, dedup_period_seconds=3600)
DAY_BEFORE = at(-3600)


def silver_config(mode: Mode) -> RebuildSilverConfig:
    return RebuildSilverConfig(days=DAYS, mode=mode, limits=LIMITS)


def rows_in(spark: SparkSession, name: str, where: str = "true") -> collections.Counter[Any]:
    """행의 다중 집합. 같은 행의 사본 수까지 비교한다."""
    return collections.Counter(tuple(row) for row in spark.table(name).where(where).collect())


def event_ids(spark: SparkSession, name: str, where: str = "true") -> list[str]:
    return sorted(row.event_id for row in spark.table(name).where(where).collect())


def test_batch_r4_verify_counts_a_changed_row_and_leaves_the_table(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R4] 값 하나를 바꾼 silver를 대조하면 differing=1로 실패하고 스냅숏이 그대로다."""
    bronze, silver = lakehouse("bronze.behavior_events"), lakehouse("silver.behavior_events")
    events(spark, [event("a"), event("b", event_type="CLICK")]).writeTo(bronze).append()
    events(spark, [event("a"), event("b", event_type="CLICK", platform="IOS")]).writeTo(
        silver
    ).append()
    before = tables.current_snapshot(spark, tables.SILVER_EVENTS)

    [result] = rebuild_silver(spark, silver_config(Mode.VERIFY))

    assert (result.differing, result.ok) == (1, False)
    assert result.previous_snapshot == before
    assert tables.current_snapshot(spark, tables.SILVER_EVENTS) == before


def test_batch_r4_verify_of_equal_rows_succeeds_ignoring_kafka_positions(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R4] 계약의 필드가 같으면 Kafka 위치가 달라도 differing=0이다."""
    bronze, silver = lakehouse("bronze.behavior_events"), lakehouse("silver.behavior_events")
    events(spark, [event("a", offset=1), event("a", offset=2)]).writeTo(bronze).append()
    events(spark, [event("a", offset=2, partition=3)]).writeTo(silver).append()

    [result] = rebuild_silver(spark, silver_config(Mode.VERIFY))

    assert (result.input_rows, result.output_rows, result.differing, result.ok) == (2, 1, 0, True)


def test_batch_r5_replace_rewrites_only_the_target_day(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R5] 교체한 날은 다시 계산한 행과 같고, 다른 날의 행은 그대로다."""
    bronze, silver = lakehouse("bronze.behavior_events"), lakehouse("silver.behavior_events")
    events(
        spark,
        [
            event("a"),
            event("b", event_type="CLICK"),
            event("quarantined", event_type="UNKNOWN"),
            event("bronze-only-day-before", occurred_at=DAY_BEFORE),
        ],
    ).writeTo(bronze).append()
    events(
        spark,
        [
            event("kept-day-before", occurred_at=DAY_BEFORE),
            event("a", platform="IOS"),
            event("wrong"),
        ],
    ).writeTo(silver).append()
    day_before = rows_in(spark, silver, "occurred_at < '2026-12-27'")

    [result] = rebuild_silver(spark, silver_config(Mode.REPLACE))

    assert result.ok
    assert event_ids(spark, silver, "occurred_at >= '2026-12-27'") == ["a", "b"]
    assert [row.platform for row in spark.table(silver).where("event_id = 'a'").collect()] == [
        "WEB"
    ]
    assert rows_in(spark, silver, "occurred_at < '2026-12-27'") == day_before
    [again] = rebuild_silver(spark, silver_config(Mode.VERIFY))
    assert again.differing == 0


def test_batch_r5_replace_fills_a_target_without_snapshots(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R5] 커밋이 없는 대상도 교체하면 다시 계산한 행과 같다. 교체 전 스냅숏은 none이다."""
    bronze, silver = lakehouse("bronze.behavior_events"), lakehouse("silver.behavior_events")
    events(spark, [event("a"), event("b")]).writeTo(bronze).append()

    [result] = rebuild_silver(spark, silver_config(Mode.REPLACE))

    assert result.line().endswith("previous_snapshot=none")
    assert event_ids(spark, silver) == ["a", "b"]


def test_batch_r6_replacing_twice_gives_the_same_rows_as_once(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R6] 같은 인자로 교체를 두 번 해도 행 집합은 한 번 한 것과 같다."""
    bronze, silver = lakehouse("bronze.behavior_events"), lakehouse("silver.behavior_events")
    events(spark, [event("a"), event("a", offset=5), event("b")]).writeTo(bronze).append()
    events(spark, [event("stale")]).writeTo(silver).append()

    rebuild_silver(spark, silver_config(Mode.REPLACE))
    once = rows_in(spark, silver)
    rebuild_silver(spark, silver_config(Mode.REPLACE))

    assert rows_in(spark, silver) == once
    assert sum(once.values()) == 2


def test_batch_r7_replace_fails_when_the_day_got_a_commit_after_reading(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R7] 읽은 스냅숏 뒤에 대상 구간에 커밋이 생기면 교체가 실패하고 그 커밋이 남는다."""
    silver = lakehouse("silver.behavior_events")
    events(spark, [event("a")]).writeTo(silver).append()
    read_at = tables.current_snapshot(spark, tables.SILVER_EVENTS)
    # 잡이 읽은 뒤 스트리밍 잡이 같은 날에 커밋한 것과 같다.
    events(spark, [event("streamed")]).writeTo(silver).append()
    recomputed = events(spark, [event("a"), event("b")])

    with pytest.raises(Exception, match="conflicting files"):
        tables.replace(spark, tables.SILVER_EVENTS, recomputed, days=DAYS, validate_from=read_at)

    assert event_ids(spark, silver) == ["a", "streamed"]


def test_batch_r7_replace_ignores_commits_outside_the_day(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R7] 구간 밖의 커밋은 교체를 막지 않는다(검증은 대상 구간만 본다)."""
    silver = lakehouse("silver.behavior_events")
    events(spark, [event("a")]).writeTo(silver).append()
    read_at = tables.current_snapshot(spark, tables.SILVER_EVENTS)
    events(spark, [event("other-day", occurred_at=DAY_BEFORE)]).writeTo(silver).append()

    tables.replace(
        spark, tables.SILVER_EVENTS, events(spark, [event("b")]), days=DAYS, validate_from=read_at
    )

    assert event_ids(spark, silver) == ["b", "other-day"]


def test_batch_r5_gold_replace_rewrites_both_tables_for_the_day(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R5] gold 두 테이블의 대상 날은 silver에서 다시 센 값과 같고, 다른 날은 그대로다."""
    silver = lakehouse("silver.behavior_events")
    counts = lakehouse("gold.behavior_counts_1m")
    products = lakehouse("gold.product_activity_1m")
    events(
        spark,
        [event("a"), event("b", event_type="ADD_TO_CART", quantity=2), event("c", product_id=None)],
    ).writeTo(silver).append()
    insert(
        spark,
        counts,
        "(TIMESTAMP '2026-12-27 01:00:00', 'VIEW', 'WEB', 99), "
        "(TIMESTAMP '2026-12-26 05:00:00', 'VIEW', 'WEB', 7)",
    )
    insert(spark, products, "(TIMESTAMP '2026-12-26 05:00:00', 'p9', 1, 0, 0, 0, 0, 0, 1)")

    verified = rebuild_gold(spark, RebuildGoldConfig(days=DAYS, mode=Mode.VERIFY))
    replaced = rebuild_gold(spark, RebuildGoldConfig(days=DAYS, mode=Mode.REPLACE))

    assert [result.ok for result in verified] == [False, False]
    assert [result.table for result in replaced] == [
        "gold.behavior_counts_1m",
        "gold.product_activity_1m",
    ]
    assert sorted(
        (row.event_type, row.event_count)
        for row in spark.table(counts).where("window_start >= '2026-12-27'").collect()
    ) == [("ADD_TO_CART", 1), ("VIEW", 2)]
    assert spark.table(counts).where("window_start < '2026-12-27'").count() == 1
    assert sorted(
        (row.product_id, row.add_quantity, row.event_count)
        for row in spark.table(products).collect()
    ) == [("p1", 2, 2), ("p9", 0, 1)]
    assert all(result.ok for result in rebuild_gold(spark, RebuildGoldConfig(DAYS, Mode.VERIFY)))


def test_batch_r2_rebuild_gold_leaves_the_category_table_alone(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R2] 교체는 gold 두 구간 테이블만 다시 쓰고 gold.category_activity_1m은 그대로 둔다.

    이 테이블은 이벤트와 그 시각의 상품·주문 변경을 결합한 값이라 silver만으로 다시 계산하지 못한다.
    """
    lakehouse("silver.behavior_events")
    lakehouse("gold.behavior_counts_1m")
    lakehouse("gold.product_activity_1m")
    category = lakehouse("gold.category_activity_1m")
    insert(
        spark,
        category,
        "(TIMESTAMP '2026-12-27 01:00:00', 'BOOK', 1, 0, 0, 0, 1, 1, 500, "
        "TIMESTAMP '2026-12-27 01:01:00')",
    )
    before = rows_in(spark, category)
    snapshot = tables.current_snapshot(spark, tables.GOLD["gold.category_activity_1m"])

    replaced = rebuild_gold(spark, RebuildGoldConfig(days=DAYS, mode=Mode.REPLACE))

    assert "gold.category_activity_1m" not in [result.table for result in replaced]
    assert rows_in(spark, category) == before
    assert tables.current_snapshot(spark, tables.GOLD["gold.category_activity_1m"]) == snapshot


def test_batch_r5_cdc_replace_makes_the_silver_table_the_merged_rows(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R5] CDC 교체가 끝나면 silver.<table>은 변경 이력을 병합한 행과 같다(테이블 전체)."""
    bronze, silver = lakehouse("bronze.cdc_products"), lakehouse("silver.products")
    spark.createDataFrame(
        [change("k1", "c", 1), change("k1", "u", 2, price=200), change("k2", "c", 3)],
        BRONZE_SCHEMA,
    ).writeTo(bronze).append()
    insert(
        spark,
        silver,
        "('k1', 'old', 'BOOK', 100, 'ON_SALE', TIMESTAMP '2026-12-27 01:02:03', 1), "
        "('deleted', 'x', 'BOOK', 1, 'ON_SALE', TIMESTAMP '2026-12-27 01:02:03', 1)",
    )

    [verified] = merge_cdc(spark, MergeCdcConfig(table="products", mode=Mode.VERIFY))
    [replaced] = merge_cdc(spark, MergeCdcConfig(table="products", mode=Mode.REPLACE))

    assert (verified.differing, verified.ok) == (2, False)
    assert (replaced.table, replaced.input_rows, replaced.output_rows) == ("silver.products", 3, 2)
    assert sorted((row.product_id, row.price) for row in spark.table(silver).collect()) == [
        ("k1", 200),
        ("k2", 100),
    ]
