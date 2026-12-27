"""Iceberg 테이블 읽기·쓰기와 유지 프로시저. 변환이나 판정을 두지 않는다.

SQL에 들어가는 이름은 names.py의 상수이고, 값은 검증한 날짜·시각·정수뿐이다.
"""

import datetime as dt
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tidelake_batch.config import CATALOG
from tidelake_batch.model import DayRange, within
from tidelake_batch.tables.names import Table


class NoTimeColumnError(ValueError):
    """일 단위로 나누지 않은 테이블에 구간을 주었다."""


@dataclass(frozen=True, slots=True)
class FileCounts:
    data_files: int
    delete_files: int


def name_of(table: Table) -> str:
    return f"{CATALOG}.{table.qualified}"


def _time_column(table: Table) -> str:
    if table.time_column is None:
        raise NoTimeColumnError(f"{table.qualified} is not partitioned by time")
    return table.time_column


def current_snapshot(spark: SparkSession, table: Table) -> int | None:
    """main 브랜치의 현재 스냅숏. 커밋이 없는 테이블은 None이다."""
    rows = spark.sql(
        f"SELECT snapshot_id FROM {name_of(table)}.refs WHERE name = 'main'"  # noqa: S608  # 이름은 상수다
    ).collect()
    return int(rows[0]["snapshot_id"]) if rows else None


def read(
    spark: SparkSession,
    table: Table,
    *,
    days: DayRange | None = None,
    snapshot: int | None = None,
) -> DataFrame:
    """테이블의 행. snapshot을 주면 그 스냅숏을, days를 주면 그 구간만 읽는다."""
    condition = None if days is None else within(_time_column(table), days)
    reader = spark.read
    if snapshot is not None:
        # Iceberg 1.12는 읽기 옵션 snapshot-id를 받지 않는다. Spark의 시간 여행 옵션을 쓴다.
        reader = reader.option("versionAsOf", str(snapshot))
    frame = reader.table(name_of(table))
    return frame if condition is None else frame.filter(condition)


def replace(
    spark: SparkSession,
    table: Table,
    rows: DataFrame,
    *,
    days: DayRange | None,
    validate_from: int | None,
) -> None:
    """구간(없으면 테이블 전체)의 행을 rows로 덮어쓴다. 커밋 하나라 반영되거나 반영되지 않는다.

    validate_from 뒤에 같은 구간에 커밋이 생겼으면 Iceberg가 ValidationException으로 커밋을 거부하고
    테이블은 그대로다(BATCH-R7). 스트리밍 잡이 쓰는 테이블을 조용히 덮어쓰지 않기 위해서다.
    구간이 일 단위 파티션과 맞아 파일 일부만 걸치는 삭제가 생기지 않는다.
    """
    condition = F.lit(True) if days is None else within(_time_column(table), days)
    writer = rows.writeTo(name_of(table)).option("isolation-level", "serializable")
    if validate_from is not None:
        writer = writer.option("validate-from-snapshot-id", str(validate_from))
    writer.overwrite(condition)


def file_counts(spark: SparkSession, table: Table) -> FileCounts:
    """현재 스냅숏이 가리키는 데이터 파일과 삭제 파일의 수."""
    name = name_of(table)
    data = spark.sql(f"SELECT count(*) AS n FROM {name}.data_files").collect()[0]["n"]  # noqa: S608
    deletes = spark.sql(f"SELECT count(*) AS n FROM {name}.delete_files").collect()[0]["n"]  # noqa: S608
    return FileCounts(data_files=int(data), delete_files=int(deletes))


def snapshot_count(spark: SparkSession, table: Table) -> int:
    rows = spark.sql(f"SELECT count(*) AS n FROM {name_of(table)}.snapshots").collect()  # noqa: S608
    return int(rows[0]["n"])


# 파일 묶음을 하나씩 다시 쓴다.
# S3 게이트웨이와 볼륨 서버가 메모리 부족으로 죽은 적이 있다(design "자원").
# 목표 크기는 프로시저의 기본값(512MB)이고, 그 75% 미만이 다시 쓸 후보다(BATCH-R10).
REWRITE_OPTIONS = (
    "map('min-input-files', '2', 'delete-file-threshold', '1', "
    "'remove-dangling-deletes', 'true', 'max-concurrent-file-group-rewrites', '1')"
)


def compact(spark: SparkSession, table: Table, *, before: dt.date | None) -> None:
    """작은 데이터 파일을 합치고(삭제를 적용해 다시 쓴다), 남은 위치 삭제 파일을 합친다.

    합친 파일은 컴팩션을 시작할 때의 순번을 받는다(use-starting-sequence-number 기본값).
    도는 동안 Flink가 커밋한 동등 삭제가 합친 파일에도 적용된다(design).
    """
    where = ""
    if before is not None and table.time_column is not None:
        where = f", where => \"{table.time_column} < TIMESTAMP '{before.isoformat()} 00:00:00'\""
    spark.sql(
        f"CALL {CATALOG}.system.rewrite_data_files(table => '{table.qualified}', "
        f"strategy => 'binpack', options => {REWRITE_OPTIONS}{where})"
    )
    spark.sql(
        f"CALL {CATALOG}.system.rewrite_position_delete_files(table => '{table.qualified}', "
        "options => map('rewrite-all', 'true'))"
    )


def expire(spark: SparkSession, table: Table, *, older_than: dt.datetime, retain_last: int) -> None:
    """older_than보다 오래된 스냅숏 중 최근 retain_last개에 들지 않는 것을 만료한다(BATCH-R13)."""
    moment = older_than.astimezone(dt.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    spark.sql(
        f"CALL {CATALOG}.system.expire_snapshots(table => '{table.qualified}', "
        f"older_than => TIMESTAMP '{moment}', retain_last => {int(retain_last)}, "
        "stream_results => true)"
    )


def rollback(spark: SparkSession, table: Table, *, snapshot_id: int) -> None:
    spark.sql(
        f"CALL {CATALOG}.system.rollback_to_snapshot(table => '{table.qualified}', "
        f"snapshot_id => {int(snapshot_id)})"
    )
