"""잡이 다루는 테이블과 일 단위 파티션의 시각 컬럼(bronze 넷, silver 넷, gold 넷).

CDC와 gold 테이블의 이름은 계약에서 생성한 정의에서 만든다. 계약에 gold 테이블이 늘면
유지보수 목록(MAINTAINED)과 maintain_tables DAG에 그대로 들어간다(BATCH-R14의 "모든 테이블").
재처리 대상은 이 목록이 아니라 잡마다 정한다(rebuild_gold는 두 테이블만).
"""

from dataclasses import dataclass
from typing import Final

from tidelake_batch.contract import CDC_SOURCES, GOLD_TABLES


class UnknownTableError(ValueError):
    """목록에 없는 테이블."""


@dataclass(frozen=True, slots=True)
class Table:
    namespace: str
    name: str
    # 일 단위로 나누는 시각 컬럼. 나누지 않은 테이블은 None이다.
    time_column: str | None

    @property
    def qualified(self) -> str:
        return f"{self.namespace}.{self.name}"


BRONZE_EVENTS: Final = Table("bronze", "behavior_events", "occurred_at")
SILVER_EVENTS: Final = Table("silver", "behavior_events", "occurred_at")
BRONZE_CDC: Final = {
    source.table: Table("bronze", f"cdc_{source.table}", "source_committed_at")
    for source in CDC_SOURCES
}
SILVER_CDC: Final = {source.table: Table("silver", source.table, None) for source in CDC_SOURCES}
GOLD: Final = {
    table.name: Table(
        namespace=table.name.split(".")[0],
        name=table.name.split(".")[1],
        time_column="window_start" if "window_start" in table.columns else None,
    )
    for table in GOLD_TABLES
}
MAINTAINED: Final = (
    BRONZE_EVENTS,
    *BRONZE_CDC.values(),
    SILVER_EVENTS,
    *SILVER_CDC.values(),
    *GOLD.values(),
)


def find(qualified: str) -> Table:
    """`<namespace>.<name>`으로 목록의 테이블을 찾는다. 없으면 Spark를 띄우기 전에 거절한다."""
    for table in MAINTAINED:
        if table.qualified == qualified:
            return table
    raise UnknownTableError(f"unknown table: {qualified}")
