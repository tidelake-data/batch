"""rebuild_silver: bronze.behavior_events의 구간에서 silver의 같은 구간을 다시 계산한다."""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.jobs import reprocess
from tidelake_batch.jobs.rebuild_silver.config import RebuildSilverConfig
from tidelake_batch.jobs.rebuild_silver.schema import COMPARE_COLUMNS
from tidelake_batch.jobs.rebuild_silver.transform import accepted_events
from tidelake_batch.quality import RunResult

JOB = "rebuild_silver"


def run(spark: SparkSession, config: RebuildSilverConfig) -> list[RunResult]:
    # 대상의 스냅숏을 먼저 잡는다. 그 뒤에 대상 구간에 생긴 커밋은 교체가 거부한다.
    previous = tables.current_snapshot(spark, tables.SILVER_EVENTS)
    source = tables.current_snapshot(spark, tables.BRONZE_EVENTS)
    bronze = tables.read(spark, tables.BRONZE_EVENTS, days=config.days, snapshot=source)
    return [
        reprocess.apply(
            spark,
            job=JOB,
            mode=config.mode,
            target=reprocess.Target(tables.SILVER_EVENTS, config.days, COMPARE_COLUMNS),
            recomputed=accepted_events(bronze, config.days, config.limits),
            input_rows=bronze.count(),
            previous=previous,
        )
    ]
