"""테스트가 직접 만드는 행. 테스트는 달라지는 값만 넘긴다.

컬럼은 streaming이 만드는 bronze·silver 행동 이벤트 테이블과 같다(계약의 필드 + Kafka 위치 셋).
"""

import datetime as dt
from collections.abc import Sequence
from typing import Any

from pyspark.sql import DataFrame, SparkSession

DAY = dt.datetime(2026, 12, 27, tzinfo=dt.UTC)
EVENT_SCHEMA = (
    "event_id string not null, event_type string not null, occurred_at timestamp not null, "
    "user_id string not null, session_id string not null, product_id string, quantity int, "
    "platform string not null, kafka_partition int not null, kafka_offset bigint not null, "
    "kafka_timestamp timestamp not null"
)

Event = tuple[Any, ...]


def at(seconds: float) -> dt.datetime:
    """구간 첫날 자정에서 seconds초 뒤."""
    return DAY + dt.timedelta(seconds=seconds)


def event(
    event_id: str,
    *,
    event_type: str = "VIEW",
    occurred_at: dt.datetime | None = None,
    delay_seconds: float = 2,
    product_id: str | None = "p1",
    quantity: int | None = None,
    platform: str = "WEB",
    session_id: str = "s1",
    offset: int = 0,
    partition: int = 0,
    arrived_at: dt.datetime | None = None,
) -> Event:
    """이벤트 한 행. 도착 시각은 발생 시각 + delay_seconds다(arrived_at을 주면 그 값)."""
    occurred = occurred_at or at(3600)
    arrived = arrived_at or occurred + dt.timedelta(seconds=delay_seconds)
    return (
        event_id,
        event_type,
        occurred,
        "u1",
        session_id,
        product_id,
        quantity,
        platform,
        partition,
        offset,
        arrived,
    )


def events(spark: SparkSession, rows: Sequence[Event]) -> DataFrame:
    return spark.createDataFrame(list(rows), EVENT_SCHEMA)
