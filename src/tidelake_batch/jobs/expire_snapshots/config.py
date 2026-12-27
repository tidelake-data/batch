"""expire_snapshots의 인자."""

import argparse
import datetime as dt
from collections.abc import Sequence
from dataclasses import dataclass

from tidelake_batch import tables
from tidelake_batch.jobs.args import add_table

# Flink의 Iceberg 커미터는 스냅숏 요약의 체크포인트 번호로 같은 커밋을 다시 하지 않는다.
# Flink가 쓴 스냅숏이 모두 만료되지 않게 이보다 적게 남기라는 인자는 거절한다
# (design "스냅숏 만료와 Flink").
MIN_RETAIN_LAST = 10


@dataclass(frozen=True, slots=True)
class ExpireConfig:
    table: tables.Table
    older_than: dt.datetime
    retain_last: int


def moment(text: str) -> dt.datetime:
    """날짜(UTC 자정)나 시간대가 붙은 ISO-8601 시각. 시간대가 없으면 거절한다."""
    try:
        value = dt.datetime.fromisoformat(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"not a time: {text!r}") from error
    if len(text) == len("2026-12-27"):
        return value.replace(tzinfo=dt.UTC)
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError(f"time needs a zone: {text!r}")
    return value.astimezone(dt.UTC)


def retain_last(text: str) -> int:
    if not text.isdigit() or int(text) < MIN_RETAIN_LAST:
        raise argparse.ArgumentTypeError(f"must keep at least {MIN_RETAIN_LAST} snapshots: {text}")
    return int(text)


def parse(argv: Sequence[str]) -> ExpireConfig:
    parser = argparse.ArgumentParser(prog="expire_snapshots")
    add_table(parser)
    parser.add_argument("--older-than", type=moment, required=True)
    parser.add_argument("--retain-last", type=retain_last, required=True)
    namespace = parser.parse_args(argv)
    return ExpireConfig(
        table=namespace.table, older_than=namespace.older_than, retain_last=namespace.retain_last
    )
