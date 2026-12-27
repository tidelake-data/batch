"""rebuild_gold의 출력 컬럼. 계약(tables.toml과 스키마)에서 생성한 정의를 쓴다."""

from typing import Final

from tidelake_batch.contract import GOLD_TABLES

_BY_NAME: Final = {table.name: table for table in GOLD_TABLES}
BEHAVIOR_COUNTS: Final = _BY_NAME["gold.behavior_counts_1m"]
PRODUCT_ACTIVITY: Final = _BY_NAME["gold.product_activity_1m"]
