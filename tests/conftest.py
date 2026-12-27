"""테스트 세션 전체가 쓰는 로컬 SparkSession 하나.

카탈로그는 임시 폴더의 파일 기반(hadoop) Iceberg다. JDK 17이나 21이 필요하다(JAVA_HOME).
이름은 운영과 같은 lakehouse라 잡의 테이블 이름이 그대로 맞는다.
"""

import sys
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from tidelake_batch.config import CATALOG, ICEBERG_RUNTIME, common_spark_settings


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("warehouse")
    prefix = f"spark.sql.catalog.{CATALOG}"
    settings = {
        **common_spark_settings(sys.executable),
        "spark.jars.packages": ICEBERG_RUNTIME,
        "spark.sql.shuffle.partitions": "2",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "hadoop",
        f"{prefix}.warehouse": str(warehouse),
        f"{prefix}.cache-enabled": "false",
    }
    builder = SparkSession.builder.master("local[2]").appName("batch-tests")
    for name, value in settings.items():
        builder = builder.config(name, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
