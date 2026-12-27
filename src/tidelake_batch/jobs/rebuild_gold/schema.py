"""rebuild_gold의 출력 컬럼. 계약(tables.toml과 스키마)에서 생성한 정의를 쓴다.

대상은 계약의 gold 테이블 전부가 아니라 silver만으로 다시 계산할 수 있는 두 테이블이다.
gold.session_funnel은 도착 순서에 따른 세션 종료에 달려 있고(GOLD-R4), gold.category_activity_1m은
이벤트를 그 시각의 상품·주문 변경(bronze CDC)과 결합한 값이라(변경 014) 넣지 않는다.
"""

from typing import Final

from tidelake_batch.contract import GOLD_TABLES

_BY_NAME: Final = {table.name: table for table in GOLD_TABLES}
BEHAVIOR_COUNTS: Final = _BY_NAME["gold.behavior_counts_1m"]
PRODUCT_ACTIVITY: Final = _BY_NAME["gold.product_activity_1m"]
