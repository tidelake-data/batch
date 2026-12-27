"""bronze의 행에서 silver에 있어야 할 행을 계산한다(BATCH-R1). 입출력 없음.

판정은 streaming의 silver 잡(BehaviorRules)과 같은 순서, 같은 경계다. 판정이 이벤트의 값만
쓰므로 bronze를 다시 읽어도 같은 결과가 나온다(SILVER.md "판정은 이벤트의 값만 쓴다").
"""

from dataclasses import dataclass
from typing import Final

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from tidelake_batch.jobs.rebuild_silver.schema import OUTPUT_COLUMNS
from tidelake_batch.model import DayRange, within

PRODUCT_EVENTS: Final = ("CLICK", "ADD_TO_CART", "REMOVE_FROM_CART")
CART_EVENTS: Final = ("ADD_TO_CART", "REMOVE_FROM_CART")
MICROS: Final = 1_000_000
_REASON: Final = "_quarantine_reason"
_RANK: Final = "_rank"


@dataclass(frozen=True, slots=True)
class Limits:
    """판정 기간(초). 이보다 넘게 미래거나 넘게 늦은 이벤트는 뺀다."""

    future_tolerance_seconds: int
    dedup_period_seconds: int


def quarantine_reason(limits: Limits) -> Column:
    """먼저 걸리는 사유 하나. 걸리지 않으면 null이다(SILVER.md의 사유 표 순서)."""
    event_type = F.col("event_type")
    # 도착 시각에서 발생 시각을 뺀 마이크로초. 음수면 발생 시각이 미래다.
    delay = F.unix_micros(F.col("kafka_timestamp")) - F.unix_micros(F.col("occurred_at"))
    quantity = F.col("quantity")
    return (
        F.when(event_type == "UNKNOWN", F.lit("UNKNOWN_EVENT_TYPE"))
        .when(
            event_type.isin(*PRODUCT_EVENTS) & F.col("product_id").isNull(),
            F.lit("MISSING_PRODUCT"),
        )
        .when(
            event_type.isin(*CART_EVENTS) & (quantity.isNull() | (quantity < 1)),
            F.lit("INVALID_QUANTITY"),
        )
        .when(-delay > limits.future_tolerance_seconds * MICROS, F.lit("FUTURE_TIMESTAMP"))
        .when(delay > limits.dedup_period_seconds * MICROS, F.lit("LATE"))
    )


def accepted_events(bronze: DataFrame, days: DayRange, limits: Limits) -> DataFrame:
    """구간의 행 가운데 규칙을 지킨 것을 event_id마다 하나씩 남긴다.

    남기는 사본은 (kafka_timestamp, kafka_partition, kafka_offset)이 가장 작은 것이다.
    같은 이벤트의 사본은 발생 시각이 같아 같은 날에 있으므로 하루씩 계산해도 결과가 같다.
    """
    first = Window.partitionBy("event_id").orderBy(
        "kafka_timestamp", "kafka_partition", "kafka_offset"
    )
    return (
        bronze.filter(within("occurred_at", days))
        .withColumn(_REASON, quarantine_reason(limits))
        .filter(F.col(_REASON).isNull())
        .withColumn(_RANK, F.row_number().over(first))
        .filter(F.col(_RANK) == 1)
        .select(*OUTPUT_COLUMNS)
    )
