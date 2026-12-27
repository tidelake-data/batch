"""rebuild_silver의 입출력 컬럼. 계약에서 생성한 필드 이름을 쓴다."""

from typing import Final

from tidelake_batch.contract import EVENT_FIELDS

KAFKA_POSITION: Final = ("kafka_partition", "kafka_offset", "kafka_timestamp")
# bronze와 silver의 행동 이벤트 테이블은 컬럼이 같다(BRONZE.md, SILVER.md).
OUTPUT_COLUMNS: Final = (*EVENT_FIELDS, *KAFKA_POSITION)
# 스트리밍은 먼저 처리한 사본을 남기므로 Kafka 위치 셋은 다를 수 있다.
# 대조는 계약의 필드만 한다(BATCH-R4).
COMPARE_COLUMNS: Final = EVENT_FIELDS
