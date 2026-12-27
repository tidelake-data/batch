"""silver의 행에서 gold 두 구간 테이블의 값을 계산한다(BATCH-R2). 입출력 없음.

규칙은 GOLD-R2, R3과 loadgen의 behavior/aggregate.py와 같다. 더하기만 써서 입력 순서와 무관하다.
상품 하나에 이벤트가 몰려도 키별 합계 하나라 Spark의 부분 집계가 나눠 더한다(조인이 없다).
"""

from typing import Final

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from tidelake_batch.jobs.rebuild_gold.schema import BEHAVIOR_COUNTS, PRODUCT_ACTIVITY
from tidelake_batch.model import DayRange, within

WINDOW_START: Final = "window_start"


def _windowed(silver: DataFrame, days: DayRange) -> DataFrame:
    """구간 안의 행에 발생 시각을 1분으로 자른 구간 시작을 붙인다."""
    return silver.filter(within("occurred_at", days)).withColumn(
        WINDOW_START, F.date_trunc("minute", F.col("occurred_at"))
    )


def _count_of(event_type: str) -> Column:
    return F.count(F.when(F.col("event_type") == event_type, 1))


def _quantity_of(event_type: str) -> Column:
    summed = F.sum(F.when(F.col("event_type") == event_type, F.col("quantity")))
    return F.coalesce(summed.cast("bigint"), F.lit(0).cast("bigint"))


def behavior_counts(silver: DataFrame, days: DayRange) -> DataFrame:
    """1분 구간, event_type, platform별 건수(gold.behavior_counts_1m)."""
    counted = (
        _windowed(silver, days)
        .groupBy(WINDOW_START, "event_type", "platform")
        .agg(F.count(F.lit(1)).alias("event_count"))
    )
    return counted.select(*BEHAVIOR_COUNTS.columns)


def product_activity(silver: DataFrame, days: DayRange) -> DataFrame:
    """1분 구간, 상품별 종류별 건수와 담은·뺀 수량(gold.product_activity_1m).

    UNKNOWN은 event_count에만 들어가고 종류별 건수에는 들어가지 않는다(GOLD.md).
    """
    grouped = (
        _windowed(silver, days)
        .filter(F.col("product_id").isNotNull())
        .groupBy(WINDOW_START, "product_id")
        .agg(
            _count_of("VIEW").alias("view_count"),
            _count_of("CLICK").alias("click_count"),
            _count_of("ADD_TO_CART").alias("add_to_cart_count"),
            _count_of("REMOVE_FROM_CART").alias("remove_from_cart_count"),
            _quantity_of("ADD_TO_CART").alias("add_quantity"),
            _quantity_of("REMOVE_FROM_CART").alias("remove_quantity"),
            F.count(F.lit(1)).alias("event_count"),
        )
    )
    return grouped.select(*PRODUCT_ACTIVITY.columns)
