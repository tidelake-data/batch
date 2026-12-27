"""merge_cdc: bronze.cdc_<table> 전체에서 silver.<table>을 다시 만든다.

MERGE INTO가 아니라 전체 덮어쓰기다. silver에는 지워진 키의 흔적이 없어, 바뀐 행만 쓰면
silver가 bronze보다 앞서 있을 때 지워진 행을 되살린다(design "검토한 대안").
"""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.contract import CDC_SOURCES
from tidelake_batch.jobs import reprocess
from tidelake_batch.jobs.merge_cdc.config import MergeCdcConfig
from tidelake_batch.jobs.merge_cdc.schema import silver_columns
from tidelake_batch.jobs.merge_cdc.transform import current_rows
from tidelake_batch.quality import RunResult

JOB = "merge_cdc"


def run(spark: SparkSession, config: MergeCdcConfig) -> list[RunResult]:
    source = next(source for source in CDC_SOURCES if source.table == config.table)
    target, origin = tables.SILVER_CDC[config.table], tables.BRONZE_CDC[config.table]
    previous = tables.current_snapshot(spark, target)
    changes = tables.read(spark, origin, snapshot=tables.current_snapshot(spark, origin))
    return [
        reprocess.apply(
            spark,
            job=JOB,
            mode=config.mode,
            target=reprocess.Target(target, None, silver_columns(source)),
            recomputed=current_rows(changes, source),
            input_rows=changes.count(),
            previous=previous,
        )
    ]
