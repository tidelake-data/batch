"""다시 계산한 행과 대상의 행을 비교해 다른 행 수를 센다(BATCH-R4)."""

from pyspark.sql import DataFrame, SparkSession

from tidelake_batch.quality import differing_rows

SCHEMA = "id string, value bigint, position bigint"


def frame(spark: SparkSession, rows: list[tuple[str, int, int]]) -> DataFrame:
    return spark.createDataFrame(rows, SCHEMA)


def test_batch_r4_one_changed_value_is_one_differing_row(spark: SparkSession) -> None:
    """[BATCH-R4] 행 하나의 값이 다르면 다른 행 수는 1이다."""
    recomputed = frame(spark, [("a", 1, 0), ("b", 2, 0)])
    target = frame(spark, [("a", 1, 0), ("b", 99, 0)])

    assert differing_rows(recomputed, target, ("id", "value")) == 1


def test_batch_r4_equal_rows_differ_by_zero(spark: SparkSession) -> None:
    """[BATCH-R4] 같으면 0이다. 비교하지 않는 컬럼(Kafka 위치 같은)의 차이는 세지 않는다."""
    recomputed = frame(spark, [("a", 1, 0), ("b", 2, 0)])
    target = frame(spark, [("b", 2, 7), ("a", 1, 9)])

    assert differing_rows(recomputed, target, ("id", "value")) == 0


def test_batch_r4_missing_and_extra_rows_are_counted(spark: SparkSession) -> None:
    """[BATCH-R4] 한쪽에만 있는 행과 같은 행의 사본 수 차이도 센다."""
    recomputed = frame(spark, [("a", 1, 0), ("b", 2, 0), ("c", 3, 0)])
    target = frame(spark, [("a", 1, 0), ("a", 1, 0)])

    assert differing_rows(recomputed, target, ("id", "value")) == 2
