"""컴팩션, 스냅숏 만료, 되돌리기를 파일 기반 Iceberg에서 검증한다(BATCH-R10, R11, R13, R16)."""

import collections
import datetime as dt
from typing import Any

import pytest
from pyspark.sql import SparkSession

from tests.integration.conftest import Create, insert
from tests.rows import at, event, events
from tidelake_batch import tables
from tidelake_batch.jobs.compact_table.config import CompactConfig
from tidelake_batch.jobs.compact_table.job import run as compact_table
from tidelake_batch.jobs.expire_snapshots.config import ExpireConfig
from tidelake_batch.jobs.expire_snapshots.job import run as expire_snapshots
from tidelake_batch.jobs.rollback_table.config import RollbackConfig
from tidelake_batch.jobs.rollback_table.job import run as rollback_table

pytestmark = pytest.mark.integration

FAR_FUTURE = dt.datetime(2100, 1, 1, tzinfo=dt.UTC)


def rows_in(spark: SparkSession, name: str) -> collections.Counter[Any]:
    return collections.Counter(tuple(row) for row in spark.table(name).collect())


def files_per_partition(spark: SparkSession, name: str) -> dict[Any, int]:
    query = f"SELECT partition, count(*) AS n FROM {name}.data_files GROUP BY partition"  # noqa: S608
    found = spark.sql(query)
    return {row["partition"][0]: row["n"] for row in found.collect()}


def snapshot_ids_by_time(spark: SparkSession, name: str) -> list[tuple[int, int]]:
    """(스냅숏, 커밋 시각의 UTC 밀리초)를 커밋 순서로. collect()의 시간대 변환을 피한다."""
    query = f"SELECT snapshot_id, unix_millis(committed_at) AS at FROM {name}.snapshots"  # noqa: S608
    found = spark.sql(f"{query} ORDER BY committed_at")
    return [(row["snapshot_id"], row["at"]) for row in found.collect()]


def append_one_by_one(spark: SparkSession, name: str, prefix: str, day_offset: float) -> None:
    for index in range(10):
        events(spark, [event(f"{prefix}{index}", occurred_at=at(day_offset + index))]).writeTo(
            name
        ).append()


def test_batch_r10_compaction_leaves_one_data_file_per_partition(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R10] 한 파티션에 작은 커밋을 10번 한 테이블을 컴팩션하면 그 파티션의 파일이 하나다."""
    bronze = lakehouse("bronze.behavior_events")
    append_one_by_one(spark, bronze, "e", 3600)
    assert files_per_partition(spark, bronze) == {dt.date(2026, 12, 27): 10}

    [result] = compact_table(spark, CompactConfig(table=tables.BRONZE_EVENTS, before=None))

    assert files_per_partition(spark, bronze) == {dt.date(2026, 12, 27): 1}
    assert "data_files_before=10 data_files_after=1" in result.line()


def test_batch_r10_compaction_before_a_day_leaves_that_day_alone(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R10] --before를 주면 그 날짜 앞의 파티션만 합친다(DAG는 닫힌 날짜만 합친다)."""
    bronze = lakehouse("bronze.behavior_events")
    append_one_by_one(spark, bronze, "old", -3600)
    append_one_by_one(spark, bronze, "today", 3600)

    compact_table(spark, CompactConfig(table=tables.BRONZE_EVENTS, before=dt.date(2026, 12, 27)))

    assert files_per_partition(spark, bronze) == {
        dt.date(2026, 12, 26): 1,
        dt.date(2026, 12, 27): 10,
    }


def test_batch_r11_compaction_and_expiry_keep_the_rows_of_a_table_with_deletes(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R11] 삭제 파일이 적용된 테이블도 컴팩션과 만료 전후의 행(모든 컬럼)이 같다."""
    silver = lakehouse("silver.products")
    # 세 행을 한 파일에 넣어야 한 행만 지울 때 위치 삭제 파일이 생긴다.
    values = ", ".join(
        f"('{key}', 'n', 'BOOK', 100, 'ON_SALE', TIMESTAMP '2026-12-27 01:02:03', 1)"
        for key in ("k1", "k2", "k3")
    )
    insert(spark, silver, values)
    insert(spark, silver, "('k4', 'n', 'BOOK', 1, 'ON_SALE', TIMESTAMP '2026-12-27 02:00:00', 2)")
    spark.sql(f"DELETE FROM {silver} WHERE product_id = 'k2'")  # noqa: S608  # 테스트의 테이블
    assert tables.file_counts(spark, tables.SILVER_CDC["products"]).delete_files == 1
    before = rows_in(spark, silver)

    compact_table(spark, CompactConfig(table=tables.SILVER_CDC["products"], before=None))
    expire_snapshots(
        spark,
        ExpireConfig(table=tables.SILVER_CDC["products"], older_than=FAR_FUTURE, retain_last=1),
    )

    assert rows_in(spark, silver) == before
    assert sorted(row[0] for row in before) == ["k1", "k3", "k4"]
    assert tables.file_counts(spark, tables.SILVER_CDC["products"]) == tables.FileCounts(1, 0)
    assert tables.snapshot_count(spark, tables.SILVER_CDC["products"]) == 1


def test_batch_r11_compaction_keeps_the_rows_of_an_append_only_table(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R11] 추가만 하는 테이블도 컴팩션 전후의 행이 같다."""
    bronze = lakehouse("bronze.behavior_events")
    append_one_by_one(spark, bronze, "e", 3600)
    before = rows_in(spark, bronze)

    compact_table(spark, CompactConfig(table=tables.BRONZE_EVENTS, before=None))

    assert rows_in(spark, bronze) == before


def category_row(category: str, hour: int, event_count: int) -> str:
    """gold.category_activity_1m의 한 행(SQL 값). 2026-12-27의 hour시 구간이다."""
    window = f"TIMESTAMP '2026-12-27 {hour:02d}:00:00'"
    emitted = f"TIMESTAMP '2026-12-27 {hour:02d}:01:00'"
    return f"({window}, '{category}', 1, 0, 0, 0, {event_count}, 0, 0, {emitted})"


def test_batch_r11_maintaining_the_category_table_keeps_rows_that_went_down(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R11] 값이 줄어 고쳐 쓴 gold.category_activity_1m도 컴팩션·만료 전후의 행이 같다.

    카테고리가 바뀌면 행의 건수가 준다(변경 014). 고쳐 쓴 흔적인 삭제 파일이 남은 채로 합친다.
    """
    gold = lakehouse("gold.category_activity_1m")
    table = tables.GOLD["gold.category_activity_1m"]
    insert(spark, gold, ", ".join(category_row(name, 1, 5) for name in ("BOOK", "FOOD", "TOY")))
    for hour in range(2, 6):
        insert(spark, gold, category_row("BOOK", hour, 1))
    # 스트리밍의 upsert처럼 키의 옛 행을 지우고 줄어든 값을 넣는다.
    removal = f"DELETE FROM {gold} WHERE category = 'FOOD' AND hour(window_start) = 1"  # noqa: S608  # 테스트의 테이블
    spark.sql(removal)
    insert(spark, gold, category_row("FOOD", 1, 2))
    assert tables.file_counts(spark, table).delete_files == 1
    before = rows_in(spark, gold)

    [compacted] = compact_table(spark, CompactConfig(table=table, before=None))
    expire_snapshots(spark, ExpireConfig(table=table, older_than=FAR_FUTURE, retain_last=1))

    assert rows_in(spark, gold) == before
    assert sorted(row[6] for row in before if row[1] == "FOOD") == [2]
    assert files_per_partition(spark, gold) == {dt.date(2026, 12, 27): 1}
    assert tables.file_counts(spark, table) == tables.FileCounts(1, 0)
    assert tables.snapshot_count(spark, table) == 1
    assert "table=gold.category_activity_1m" in compacted.line()


def test_batch_r13_expiry_keeps_snapshots_from_the_cutoff_and_the_most_recent(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R13] 스냅숏 6개에서 넷째의 시각과 N=2를 주면 넷째 이후와 최근 2개만 남는다."""
    bronze = lakehouse("bronze.behavior_events")
    for index in range(6):
        events(spark, [event(f"e{index}")]).writeTo(bronze).append()
    snapshots = snapshot_ids_by_time(spark, bronze)
    fourth_at = dt.datetime.fromtimestamp(snapshots[3][1] / 1000, tz=dt.UTC)

    [result] = expire_snapshots(
        spark, ExpireConfig(table=tables.BRONZE_EVENTS, older_than=fourth_at, retain_last=2)
    )

    assert [snapshot for snapshot, _ in snapshot_ids_by_time(spark, bronze)] == [
        snapshot for snapshot, _ in snapshots[3:]
    ]
    assert "snapshots_before=6 snapshots_after=3" in result.line()


def test_batch_r16_rollback_restores_the_rows_of_the_snapshot(
    spark: SparkSession, lakehouse: Create
) -> None:
    """[BATCH-R16] 행을 더한 뒤 그 전 스냅숏으로 되돌리면 더한 행이 없다."""
    silver = lakehouse("silver.behavior_events")
    events(spark, [event("a"), event("b")]).writeTo(silver).append()
    snapshot = tables.current_snapshot(spark, tables.SILVER_EVENTS)
    assert snapshot is not None
    before = rows_in(spark, silver)
    events(spark, [event("added")]).writeTo(silver).append()

    [result] = rollback_table(
        spark, RollbackConfig(table=tables.SILVER_EVENTS, snapshot_id=snapshot)
    )

    assert rows_in(spark, silver) == before
    assert tables.current_snapshot(spark, tables.SILVER_EVENTS) == snapshot
    assert f"current_snapshot={snapshot}" in result.line()
