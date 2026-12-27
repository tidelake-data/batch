"""잡이 다루는 테이블 목록(bronze 넷, silver 넷, gold 넷)과 어댑터의 경계."""

import datetime as dt

import pytest
from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.model import DayRange


def test_the_list_has_every_table_with_its_partition_column() -> None:
    names = {table.qualified: table.time_column for table in tables.MAINTAINED}

    assert names == {
        "bronze.behavior_events": "occurred_at",
        "bronze.cdc_products": "source_committed_at",
        "bronze.cdc_customers": "source_committed_at",
        "bronze.cdc_orders": "source_committed_at",
        "silver.behavior_events": "occurred_at",
        "silver.products": None,
        "silver.customers": None,
        "silver.orders": None,
        "gold.behavior_counts_1m": "window_start",
        "gold.product_activity_1m": "window_start",
        "gold.session_funnel": None,
        "gold.category_activity_1m": "window_start",
    }


def test_batch_r14_the_category_table_is_maintained_by_day() -> None:
    """[BATCH-R14] contracts 0.7.0의 gold.category_activity_1m도 유지 대상이고 날짜로 나뉜다."""
    table = tables.find("gold.category_activity_1m")

    assert table == tables.GOLD["gold.category_activity_1m"]
    assert table.time_column == "window_start"


def test_find_rejects_tables_outside_the_list() -> None:
    assert tables.find("silver.orders") == tables.SILVER_CDC["orders"]
    with pytest.raises(tables.UnknownTableError):
        tables.find("lakehouse.silver.orders")


def test_reading_an_interval_of_an_unpartitioned_table_is_rejected(spark: SparkSession) -> None:
    days = DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))

    with pytest.raises(tables.NoTimeColumnError):
        tables.read(spark, tables.SILVER_CDC["orders"], days=days)
