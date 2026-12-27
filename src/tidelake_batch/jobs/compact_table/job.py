"""compact_table: 작은 데이터 파일과 삭제 파일을 합친다. 데이터 잡과 섞지 않는다(batch.md)."""

from pyspark.sql import SparkSession

from tidelake_batch import tables
from tidelake_batch.jobs.compact_table.config import CompactConfig
from tidelake_batch.quality import MaintenanceResult

JOB = "compact_table"


def run(spark: SparkSession, config: CompactConfig) -> list[MaintenanceResult]:
    before = tables.file_counts(spark, config.table)
    tables.compact(spark, config.table, before=config.before)
    after = tables.file_counts(spark, config.table)
    return [
        MaintenanceResult(
            job=JOB,
            table=config.table.qualified,
            counts=(
                ("data_files_before", before.data_files),
                ("data_files_after", after.data_files),
                ("delete_files_before", before.delete_files),
                ("delete_files_after", after.delete_files),
            ),
        )
    ]
