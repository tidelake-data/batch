"""bronze.cdc_<table>의 변경 이력에서 silver.<table>의 현재 행을 계산한다(BATCH-R3). 입출력 없음.

규칙은 BRONZE-R13과 같다: 기본 키마다 source_lsn이 가장 큰 레코드를 남기고, 그것이 삭제면 뺀다.
"""

from typing import Final

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from tidelake_batch.contract import CdcSource
from tidelake_batch.jobs.merge_cdc.schema import SOURCE_LSN, silver_columns

DELETE: Final = "d"
_RANK: Final = "_rank"


def current_rows(changes: DataFrame, source: CdcSource) -> DataFrame:
    """키마다 마지막 변경 하나를 silver의 컬럼으로 돌려준다.

    같은 위치 값의 재전송은 내용이 같아 어느 것을 남겨도 같다.
    고르는 순서를 정하려고 Kafka 위치를 더한다.
    위치 값이 없는 레코드는 가장 앞선 변경으로 본다.
    """
    last = Window.partitionBy(*source.primary_key).orderBy(
        F.col(SOURCE_LSN).desc_nulls_last(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    latest = (
        changes.withColumn(_RANK, F.row_number().over(last))
        .filter(F.col(_RANK) == 1)
        .filter(F.col("op").isNull() | (F.col("op") != DELETE))
    )
    # 계약에서는 커넥터가 내보내는 ISO-8601 문자열이다. silver에서는 시각이다(CDC.md).
    typed = [
        F.col(name).cast("timestamp").alias(name) if name in source.timestamp_columns else name
        for name in silver_columns(source)
    ]
    return latest.select(*typed)
