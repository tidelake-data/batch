"""통합 테스트의 테이블. 파일 기반 Iceberg 카탈로그에 streaming이 만드는 것과 같은 모양으로 만든다.

잡은 테이블을 만들지 않는다(batch.md). 테이블은 테스트가 만들고 테스트마다 지운다.
"""

from collections.abc import Callable, Iterator

import pytest
from pyspark.sql import SparkSession

from tests.rows import EVENT_SCHEMA
from tidelake_batch.config import CATALOG

EVENTS = f"({EVENT_SCHEMA}) USING iceberg PARTITIONED BY (days(occurred_at))"
DDL = {
    "bronze.behavior_events": EVENTS,
    "silver.behavior_events": EVENTS,
    "gold.behavior_counts_1m": (
        "(window_start timestamp not null, event_type string not null, platform string not null, "
        "event_count bigint not null) USING iceberg PARTITIONED BY (days(window_start))"
    ),
    "gold.product_activity_1m": (
        "(window_start timestamp not null, product_id string not null, view_count bigint not null, "
        "click_count bigint not null, add_to_cart_count bigint not null, "
        "remove_from_cart_count bigint not null, add_quantity bigint not null, "
        "remove_quantity bigint not null, event_count bigint not null) "
        "USING iceberg PARTITIONED BY (days(window_start))"
    ),
    # 상품·주문과 결합한 결과라 값이 줄 수 있다(변경 014). emitted_at은 ClickHouse 사본의 버전이다.
    "gold.category_activity_1m": (
        "(window_start timestamp not null, category string not null, view_count bigint not null, "
        "click_count bigint not null, add_to_cart_count bigint not null, "
        "add_amount bigint not null, event_count bigint not null, order_count bigint not null, "
        "order_amount bigint not null, emitted_at timestamp not null) "
        "USING iceberg PARTITIONED BY (days(window_start))"
    ),
    "bronze.cdc_products": (
        "(product_id string not null, name string not null, category string not null, "
        "price bigint not null, status string not null, updated_at string not null, op string, "
        "source_lsn bigint, source_ts_ms bigint, source_committed_at timestamp, "
        "kafka_partition int not null, kafka_offset bigint not null, "
        "kafka_timestamp timestamp not null) "
        "USING iceberg PARTITIONED BY (days(source_committed_at))"
    ),
    "silver.products": (
        "(product_id string not null, name string not null, category string not null, "
        "price bigint not null, status string not null, updated_at timestamp not null, "
        "source_lsn bigint) USING iceberg"
    ),
}
# gold와 CDC silver는 키로 고쳐 쓰는 테이블이다(streaming이 식별자 필드를 둔다).
IDENTIFIERS = {
    "gold.behavior_counts_1m": "window_start, event_type, platform",
    "gold.product_activity_1m": "window_start, product_id",
    "gold.category_activity_1m": "window_start, category",
    "silver.products": "product_id",
}

Create = Callable[[str], str]


def insert(spark: SparkSession, name: str, rows: str) -> None:
    """테스트가 만든 테이블에 SQL 값 목록(`(...), (...)`)으로 행을 넣는다."""
    spark.sql(f"INSERT INTO {name} VALUES {rows}")  # noqa: S608  # 이름과 값은 테스트가 정한다


@pytest.fixture
def lakehouse(spark: SparkSession) -> Iterator[Create]:
    """`create("silver.behavior_events")`가 빈 테이블을 만들고 카탈로그를 붙인 이름을 돌려준다."""
    created: list[str] = []

    def create(qualified: str) -> str:
        name = f"{CATALOG}.{qualified}"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{qualified.split('.')[0]}")
        spark.sql(
            f"CREATE TABLE {name} {DDL[qualified]} TBLPROPERTIES ('format-version'='2', "
            "'write.delete.mode'='merge-on-read')"
        )
        if qualified in IDENTIFIERS:
            spark.sql(f"ALTER TABLE {name} SET IDENTIFIER FIELDS {IDENTIFIERS[qualified]}")
        created.append(name)
        return name

    yield create
    for name in created:
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")
