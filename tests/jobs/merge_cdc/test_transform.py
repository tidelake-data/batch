"""CDC의 변경 이력에서 원천 테이블의 현재 행을 계산한다(BATCH-R3)."""

import datetime as dt
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tidelake_batch.contract import CDC_SOURCES
from tidelake_batch.jobs.merge_cdc.transform import current_rows

PRODUCTS = next(source for source in CDC_SOURCES if source.table == "products")
BRONZE_SCHEMA = (
    "product_id string not null, name string not null, category string not null, "
    "price bigint not null, status string not null, updated_at string not null, op string, "
    "source_lsn bigint, source_ts_ms bigint, source_committed_at timestamp, "
    "kafka_partition int not null, kafka_offset bigint not null, kafka_timestamp timestamp not null"
)
COMMITTED = dt.datetime(2026, 12, 27, 1, tzinfo=dt.UTC)


def change(key: str, op: str, lsn: int, *, price: int = 100, offset: int = 0) -> tuple[Any, ...]:
    return (
        key,
        f"name-{key}",
        "BOOK",
        price,
        "ON_SALE",
        "2026-12-27T01:02:03.456789Z",
        op,
        lsn,
        1_798_336_923_456,
        COMMITTED,
        0,
        offset,
        COMMITTED,
    )


def merged(spark: SparkSession, rows: list[tuple[Any, ...]]) -> dict[str, dict[str, Any]]:
    frame: DataFrame = current_rows(spark.createDataFrame(rows, BRONZE_SCHEMA), PRODUCTS)
    return {row.product_id: row.asDict() for row in frame.collect()}


def test_batch_r3_keeps_the_change_with_the_largest_position_per_key(spark: SparkSession) -> None:
    """[BATCH-R3] 키마다 source_lsn이 가장 큰 레코드가 남는다. 늦게 온 옛 변경은 무시된다."""
    rows = [
        change("k1", "c", 1, price=100, offset=0),
        change("k1", "u", 3, price=300, offset=1),
        # 순서가 뒤바뀌어 나중에 들어온 옛 변경.
        change("k1", "u", 2, price=200, offset=2),
    ]

    result = merged(spark, rows)

    assert result["k1"]["price"] == 300
    assert result["k1"]["source_lsn"] == 3


def test_batch_r3_drops_keys_whose_last_change_is_a_delete(spark: SparkSession) -> None:
    """[BATCH-R3] 마지막 변경이 삭제인 키는 없고, 지운 뒤 다시 넣은 키는 남는다."""
    rows = [
        change("gone", "c", 1),
        change("gone", "d", 5),
        change("back", "c", 1),
        change("back", "d", 2),
        change("back", "c", 3, price=700),
    ]

    result = merged(spark, rows)

    assert set(result) == {"back"}
    assert result["back"]["price"] == 700


def test_batch_r3_a_resent_record_gives_one_row(spark: SparkSession) -> None:
    """[BATCH-R3] 커넥터가 같은 레코드를 다시 보내도 행은 하나다."""
    rows = [change("k", "r", 7, offset=0), change("k", "r", 7, offset=1)]

    assert list(merged(spark, rows)) == ["k"]


def test_batch_r3_rows_have_the_source_columns_and_typed_timestamps(spark: SparkSession) -> None:
    """[BATCH-R3] 행은 원천의 컬럼과 source_lsn이고, timestamptz 컬럼은 시각 타입이다."""
    frame = current_rows(spark.createDataFrame([change("k", "c", 1)], BRONZE_SCHEMA), PRODUCTS)

    assert tuple(frame.columns) == (*PRODUCTS.columns, "source_lsn")
    # collect()는 시각을 실행하는 곳의 시간대로 돌려준다. 시간대와 무관하게 마이크로초로 비교한다.
    micros = frame.select(F.unix_micros("updated_at").alias("at")).collect()[0]["at"]
    expected = dt.datetime(2026, 12, 27, 1, 2, 3, 456789, tzinfo=dt.UTC)
    assert micros == int(expected.timestamp()) * 1_000_000 + expected.microsecond
