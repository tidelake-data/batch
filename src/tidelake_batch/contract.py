"""contracts 5ebec3e2787a의 topics.toml, tables.toml, sources.toml과 스키마에서 생성했다.

직접 고치지 않는다. 다시 만들기: uv run python tools/generate_types.py
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class GoldTable:
    name: str
    key: tuple[str, ...]
    # ClickHouse 사본이 키마다 남길 행을 가리는 컬럼(tables.toml의 version).
    version: str
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CdcSource:
    table: str
    primary_key: tuple[str, ...]
    columns: tuple[str, ...]
    timestamp_columns: tuple[str, ...]


# commerce.behavior.v1의 필드. 행동 이벤트의 bronze와 silver는 뒤에 Kafka 위치 셋을 둔다.
EVENT_FIELDS: Final = (
    "event_id",
    "event_type",
    "occurred_at",
    "user_id",
    "session_id",
    "product_id",
    "quantity",
    "platform",
)

GOLD_TABLES: Final = (
    GoldTable(
        name="gold.behavior_counts_1m",
        key=("window_start", "event_type", "platform"),
        version="event_count",
        columns=("window_start", "event_type", "platform", "event_count"),
    ),
    GoldTable(
        name="gold.product_activity_1m",
        key=("window_start", "product_id"),
        version="event_count",
        columns=(
            "window_start",
            "product_id",
            "view_count",
            "click_count",
            "add_to_cart_count",
            "remove_from_cart_count",
            "add_quantity",
            "remove_quantity",
            "event_count",
        ),
    ),
    GoldTable(
        name="gold.session_funnel",
        key=("session_id",),
        version="event_count",
        columns=(
            "session_id",
            "event_count",
            "first_event_at",
            "last_event_at",
            "first_view_at",
            "first_click_at",
            "first_add_to_cart_at",
        ),
    ),
    GoldTable(
        name="gold.category_activity_1m",
        key=("window_start", "category"),
        version="emitted_at",
        columns=(
            "window_start",
            "category",
            "view_count",
            "click_count",
            "add_to_cart_count",
            "add_amount",
            "event_count",
            "order_count",
            "order_amount",
            "emitted_at",
        ),
    ),
)

# 원천 테이블. silver.<table>의 컬럼은 columns 뒤에 source_lsn이다.
CDC_SOURCES: Final = (
    CdcSource(
        table="products",
        primary_key=("product_id",),
        columns=("product_id", "name", "category", "price", "status", "updated_at"),
        timestamp_columns=("updated_at",),
    ),
    CdcSource(
        table="customers",
        primary_key=("customer_id",),
        columns=("customer_id", "grade", "region", "status", "updated_at"),
        timestamp_columns=("updated_at",),
    ),
    CdcSource(
        table="orders",
        primary_key=("order_id",),
        columns=(
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "amount",
            "status",
            "ordered_at",
            "updated_at",
        ),
        timestamp_columns=("ordered_at", "updated_at"),
    ),
)
