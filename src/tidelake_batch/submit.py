"""잡 이름과 구간에서 태스크가 실행할 명령을 만든다(BATCH-R17). 입출력 없음.

DAG 파일이 정의만 가지게 한다. 실행 방식(호스트의 uv와 local 모드, ADR-0011)을 바꿀 때
고칠 곳이 이 파일이다.
"""

import shlex
from collections.abc import Sequence
from typing import Final

# Airflow가 태스크를 실행할 때 채우는 값. 데이터 구간은 날짜로 넘긴다(잡이 날짜 단위만 받는다).
DATA_START: Final = "{{ data_interval_start | ds }}"
DATA_END: Final = "{{ data_interval_end | ds }}"
# 스냅숏 만료의 기준. 데이터 구간의 끝에서 7일 전이다(design "스냅숏 만료와 Flink").
WEEK_BEFORE_END: Final = "{{ macros.ds_add(data_interval_end | ds, -7) }}"
# DAG의 params.mode. Param의 enum이 verify, replace만 받는다.
MODE: Final = "{{ params.mode }}"
DAG_RETAIN_LAST: Final = 20
JOBS: Final = frozenset(
    {
        "rebuild_silver",
        "rebuild_gold",
        "merge_cdc",
        "compact_table",
        "expire_snapshots",
        "rollback_table",
    }
)


class UnknownJobError(ValueError):
    """없는 잡의 명령을 만들려 했다."""


def _is_template(value: str) -> bool:
    return value.startswith("{{") and value.endswith("}}")


def command(job: str, arguments: Sequence[tuple[str, str]]) -> str:
    """`uv run python -m tidelake_batch.jobs.<job> --<이름> <값> ...`.

    템플릿은 Airflow가 먼저 채우므로 그대로 두고, 나머지 값은 셸에서 인자 하나가 되게 감싼다.
    """
    if job not in JOBS:
        raise UnknownJobError(f"unknown job: {job}")
    parts = ["uv", "run", "python", "-m", f"tidelake_batch.jobs.{job}"]
    for name, value in arguments:
        parts += [f"--{name}", value]
    return " ".join(part if _is_template(part) else shlex.quote(part) for part in parts)


def rebuild(job: str) -> str:
    """구간 재처리 잡. 구간은 데이터 구간, 모드는 DAG의 params.mode다."""
    return command(job, [("start", DATA_START), ("end", DATA_END), ("mode", MODE)])


def merge(table: str) -> str:
    """CDC 병합. 현재 상태라 구간이 없다."""
    return command("merge_cdc", [("table", table), ("mode", MODE)])


def compact(table: str) -> str:
    """데이터 구간의 끝 앞, 닫힌 날짜의 파티션만 합친다."""
    return command("compact_table", [("table", table), ("before", DATA_END)])


def expire(table: str) -> str:
    return command(
        "expire_snapshots",
        [("table", table), ("older-than", WEEK_BEFORE_END), ("retain-last", str(DAG_RETAIN_LAST))],
    )
