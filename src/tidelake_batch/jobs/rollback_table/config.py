"""rollback_table의 인자."""

import argparse
from collections.abc import Sequence
from dataclasses import dataclass

from tidelake_batch import tables
from tidelake_batch.jobs.args import add_table


@dataclass(frozen=True, slots=True)
class RollbackConfig:
    table: tables.Table
    # 재처리 잡의 결과 줄에 남은 previous_snapshot.
    snapshot_id: int


def parse(argv: Sequence[str]) -> RollbackConfig:
    parser = argparse.ArgumentParser(prog="rollback_table")
    add_table(parser)
    parser.add_argument("--snapshot-id", type=int, required=True)
    namespace = parser.parse_args(argv)
    return RollbackConfig(table=namespace.table, snapshot_id=namespace.snapshot_id)
