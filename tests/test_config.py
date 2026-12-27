"""접속 설정은 환경변수에서 읽고, 빠진 이름을 한꺼번에 알린다."""

from pathlib import Path

import pytest

from tidelake_batch.config import (
    CATALOG,
    CatalogSettings,
    MissingSettingError,
    catalog_spark_settings,
)

ENV = {
    "CATALOG_URI": "https://localhost:8181/api/catalog",
    "CATALOG_WAREHOUSE": "lakehouse",
    "CATALOG_BATCH_CLIENT_ID": "batch",
    "CATALOG_BATCH_CLIENT_SECRET": "dummy-secret",
    "S3_ENDPOINT": "https://localhost:8333",
    "S3_BATCH_ACCESS_KEY": "dummy-key",
    "S3_BATCH_SECRET_KEY": "dummy-secret-key",
    "LOCAL_CA_FILE": "/etc/tidelake/ca.crt",
    "JAVA_HOME": "/opt/jdk",
}


def test_settings_are_read_from_the_environment() -> None:
    settings = CatalogSettings.from_env(ENV)

    assert settings.client_id == "batch"
    assert settings.ca_file == Path("/etc/tidelake/ca.crt")


def test_missing_settings_are_reported_together() -> None:
    env = {key: value for key, value in ENV.items() if not key.startswith("S3_BATCH")}

    with pytest.raises(MissingSettingError, match="S3_BATCH_ACCESS_KEY, S3_BATCH_SECRET_KEY"):
        CatalogSettings.from_env(env)


def test_catalog_settings_use_the_batch_account_over_tls() -> None:
    settings = catalog_spark_settings(
        CatalogSettings.from_env(ENV), Path("/var/lib/tidelake/trust.jks")
    )
    prefix = f"spark.sql.catalog.{CATALOG}"

    assert settings[f"{prefix}.uri"].startswith("https://")
    assert settings[f"{prefix}.credential"] == "batch:dummy-secret"
    assert settings[f"{prefix}.s3.access-key-id"] == "dummy-key"
    assert "trustStore=/var/lib/tidelake/trust.jks" in settings["spark.driver.extraJavaOptions"]
