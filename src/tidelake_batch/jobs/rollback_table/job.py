"""rollback_table: 테이블을 지정한 스냅숏으로 되돌린다. 그 뒤의 커밋은 현재 상태에서 사라진다."""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.jobs.rollback_table.config import RollbackConfig
from tidelake_batch.quality import MaintenanceResult

JOB = "rollback_table"


def run(spark: SparkSession, config: RollbackConfig) -> list[MaintenanceResult]:
    previous = tables.current_snapshot(spark, config.table)
    tables.rollback(spark, config.table, snapshot_id=config.snapshot_id)
    current = tables.current_snapshot(spark, config.table)
    return [
        MaintenanceResult(
            job=JOB,
            table=config.table.qualified,
            counts=(("previous_snapshot", previous), ("current_snapshot", current)),
        )
    ]
