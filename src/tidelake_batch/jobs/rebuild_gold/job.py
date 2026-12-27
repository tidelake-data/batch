"""rebuild_gold: silver.behavior_events의 구간에서 gold 두 구간 테이블을 다시 계산한다."""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.jobs import reprocess
from tidelake_batch.jobs.rebuild_gold.config import RebuildGoldConfig
from tidelake_batch.jobs.rebuild_gold.schema import BEHAVIOR_COUNTS, PRODUCT_ACTIVITY
from tidelake_batch.jobs.rebuild_gold.transform import behavior_counts, product_activity
from tidelake_batch.quality import RunResult

JOB = "rebuild_gold"


def run(spark: SparkSession, config: RebuildGoldConfig) -> list[RunResult]:
    counts_table = tables.GOLD[BEHAVIOR_COUNTS.name]
    products_table = tables.GOLD[PRODUCT_ACTIVITY.name]
    # 두 대상의 스냅숏을 읽기 전에 잡는다(BATCH-R7).
    previous = {
        table: tables.current_snapshot(spark, table) for table in (counts_table, products_table)
    }
    source = tables.current_snapshot(spark, tables.SILVER_EVENTS)
    silver = tables.read(spark, tables.SILVER_EVENTS, days=config.days, snapshot=source)
    input_rows = silver.count()
    plans = (
        (counts_table, BEHAVIOR_COUNTS.columns, behavior_counts(silver, config.days)),
        (products_table, PRODUCT_ACTIVITY.columns, product_activity(silver, config.days)),
    )
    return [
        reprocess.apply(
            spark,
            job=JOB,
            mode=config.mode,
            target=reprocess.Target(table, config.days, columns),
            recomputed=recomputed,
            input_rows=input_rows,
            previous=previous[table],
        )
        for table, columns, recomputed in plans
    ]
