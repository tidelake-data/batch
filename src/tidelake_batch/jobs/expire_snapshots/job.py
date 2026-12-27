"""expire_snapshots: 오래된 스냅숏을 만료하고, 그 스냅숏만 가리키던 파일을 지운다."""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.jobs.expire_snapshots.config import ExpireConfig
from tidelake_batch.quality import MaintenanceResult

JOB = "expire_snapshots"


def run(spark: SparkSession, config: ExpireConfig) -> list[MaintenanceResult]:
    before = tables.snapshot_count(spark, config.table)
    tables.expire(spark, config.table, older_than=config.older_than, retain_last=config.retain_last)
    after = tables.snapshot_count(spark, config.table)
    return [
        MaintenanceResult(
            job=JOB,
            table=config.table.qualified,
            counts=(("snapshots_before", before), ("snapshots_after", after)),
        )
    ]
