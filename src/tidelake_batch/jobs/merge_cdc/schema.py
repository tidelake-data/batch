"""merge_cdc의 출력 컬럼. 계약(sources.toml)에서 생성한 정의를 쓴다."""

from typing import Final

from tidelake_batch.contract import CdcSource

# silver에 남겨 행이 어느 변경까지 반영했는지 보인다(CDC.md).
SOURCE_LSN: Final = "source_lsn"


def silver_columns(source: CdcSource) -> tuple[str, ...]:
    """silver.<table>의 컬럼: 원천의 컬럼과 위치 값."""
    return (*source.columns, SOURCE_LSN)
