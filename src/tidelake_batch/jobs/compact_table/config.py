"""compact_table의 인자."""

import argparse
import datetime as dt
from collections.abc import Sequence
from dataclasses import dataclass

from tidelake_batch import tables
from tidelake_batch.jobs.args import add_table, day


@dataclass(frozen=True, slots=True)
class CompactConfig:
    table: tables.Table
    # 이 날짜 앞의 파티션만 합친다. None이면 테이블 전체다. 나누지 않은 테이블에는 쓰이지 않는다.
    before: dt.date | None


def parse(argv: Sequence[str]) -> CompactConfig:
    parser = argparse.ArgumentParser(prog="compact_table")
    add_table(parser)
    parser.add_argument("--before", type=day, default=None, help="이 날짜(UTC) 앞의 파티션만")
    namespace = parser.parse_args(argv)
    return CompactConfig(table=namespace.table, before=namespace.before)
