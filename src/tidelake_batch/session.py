"""계정 batch로 Polaris와 S3에 붙는 SparkSession.

실행 위치(호스트의 local 모드)를 아는 곳은 여기와 config.py다.

실제 카탈로그에 붙는 조립이라 단위 테스트에서 빼고 메인 레포의 e2e가 검증한다(design, ADR-0011).
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from tidelake_batch.config import (
    TRUSTSTORE_PASSWORD,
    CatalogSettings,
    catalog_spark_settings,
    common_spark_settings,
)


def truststore(settings: CatalogSettings, workdir: Path) -> Path:
    """JDK의 기본 신뢰 저장소에 로컬 CA를 더한 사본. Spark가 카탈로그와 S3의 인증서를 믿게 한다."""
    target = workdir / "truststore.jks"
    shutil.copyfile(settings.java_home / "lib" / "security" / "cacerts", target)
    subprocess.run(  # noqa: S603  # JDK의 keytool에 고정된 인자와 설정의 경로만 넘긴다
        [
            str(settings.java_home / "bin" / "keytool"),
            "-importcert",
            "-noprompt",
            "-alias",
            "tidelake-local-ca",
            "-file",
            str(settings.ca_file),
            "-keystore",
            str(target),
            "-storepass",
            TRUSTSTORE_PASSWORD,
        ],
        check=True,
        capture_output=True,
    )
    return target


def open_session(settings: CatalogSettings, job: str) -> SparkSession:
    """드라이버 하나의 local[2] 세션(design "자원")."""
    workdir = Path(tempfile.mkdtemp(prefix="tidelake-batch-"))
    values = {
        **common_spark_settings(sys.executable),
        **catalog_spark_settings(settings, truststore(settings, workdir)),
    }
    builder = SparkSession.builder.master("local[2]").appName(job)
    for name, value in values.items():
        builder = builder.config(name, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
