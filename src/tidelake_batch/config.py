"""카탈로그와 오브젝트 스토리지의 접속 설정, Spark 설정 묶음. 진입점에서 한 번 읽는다.

실행 위치(호스트의 local 모드)에 묶인 값은 여기와 session.py에만 둔다(ADR-0011).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final

# streaming이 쓰는 Iceberg와 같은 판이다(ADR-0008, ADR-0011).
ICEBERG_VERSION: Final = "1.12.0"
ICEBERG_RUNTIME: Final = f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}"
ICEBERG_AWS_BUNDLE: Final = f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}"
CATALOG: Final = "lakehouse"
TRUSTSTORE_PASSWORD: Final = "changeit"  # noqa: S105  # JDK 신뢰 저장소의 공개된 기본값이다. 비밀이 아니다


class MissingSettingError(ValueError):
    """필요한 환경변수가 없다."""


@dataclass(frozen=True, slots=True)
class CatalogSettings:
    """계정 batch로 Polaris와 S3에 붙는 값. 이름은 .env.example에 있다."""

    catalog_uri: str
    warehouse: str
    client_id: str
    client_secret: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    ca_file: Path
    java_home: Path

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "CatalogSettings":
        names = {
            "catalog_uri": "CATALOG_URI",
            "warehouse": "CATALOG_WAREHOUSE",
            "client_id": "CATALOG_BATCH_CLIENT_ID",
            "client_secret": "CATALOG_BATCH_CLIENT_SECRET",
            "s3_endpoint": "S3_ENDPOINT",
            "s3_access_key": "S3_BATCH_ACCESS_KEY",
            "s3_secret_key": "S3_BATCH_SECRET_KEY",
            "ca_file": "LOCAL_CA_FILE",
            "java_home": "JAVA_HOME",
        }
        missing = [name for name in names.values() if not env.get(name)]
        if missing:
            raise MissingSettingError(f"missing environment variables: {', '.join(missing)}")
        values = {field: env[name] for field, name in names.items()}
        return cls(
            catalog_uri=values["catalog_uri"],
            warehouse=values["warehouse"],
            client_id=values["client_id"],
            client_secret=values["client_secret"],
            s3_endpoint=values["s3_endpoint"],
            s3_access_key=values["s3_access_key"],
            s3_secret_key=values["s3_secret_key"],
            ca_file=Path(values["ca_file"]),
            java_home=Path(values["java_home"]),
        )


def common_spark_settings(python: str) -> dict[str, str]:
    """어디서 띄우든 같은 설정. 테스트의 로컬 세션도 이것을 쓴다."""
    return {
        # 프로시저(CALL)와 식별자 필드 같은 Iceberg의 SQL 확장.
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        # macOS에서 드라이버가 바깥 주소에 묶이면 뜨지 못한다.
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.ui.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        # 작업 프로세스가 드라이버와 같은 Python을 쓰게 한다. 다르면 Spark가 실행을 거부한다.
        "spark.pyspark.python": python,
    }


def catalog_spark_settings(settings: CatalogSettings, truststore: Path) -> dict[str, str]:
    """Polaris(REST)와 S3에 TLS와 계정 batch의 자격 증명으로 붙는 설정."""
    prefix = f"spark.sql.catalog.{CATALOG}"
    trust = f"-Djavax.net.ssl.trustStore={truststore}"
    trust += f" -Djavax.net.ssl.trustStorePassword={TRUSTSTORE_PASSWORD}"
    return {
        "spark.jars.packages": f"{ICEBERG_RUNTIME},{ICEBERG_AWS_BUNDLE}",
        "spark.driver.extraJavaOptions": trust,
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": settings.catalog_uri,
        f"{prefix}.warehouse": settings.warehouse,
        f"{prefix}.credential": f"{settings.client_id}:{settings.client_secret}",
        f"{prefix}.scope": "PRINCIPAL_ROLE:ALL",
        f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        # 교체의 동시 커밋 검증은 읽기 시작한 때의 스냅숏을 기준으로 한다. 캐시가 옛 스냅숏을
        # 돌려주면 그 뒤의 커밋을 보지 못한다.
        f"{prefix}.cache-enabled": "false",
        # 카탈로그는 클러스터 안의 S3 주소를 알려 준다. 호스트에서는 호스트용 주소로 붙는다.
        f"{prefix}.s3.endpoint": settings.s3_endpoint,
        f"{prefix}.s3.access-key-id": settings.s3_access_key,
        f"{prefix}.s3.secret-access-key": settings.s3_secret_key,
        f"{prefix}.s3.path-style-access": "true",
        f"{prefix}.client.region": "us-east-1",
    }
