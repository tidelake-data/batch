"""merge_cdc의 인자."""

import argparse
from collections.abc import Sequence
from dataclasses import dataclass

from tidelake_batch.contract import CDC_SOURCES
from tidelake_batch.jobs.args import add_mode
from tidelake_batch.model import Mode


@dataclass(frozen=True, slots=True)
class MergeCdcConfig:
    # 원천 테이블 이름(products, customers, orders).
    table: str
    mode: Mode


def parse(argv: Sequence[str]) -> MergeCdcConfig:
    parser = argparse.ArgumentParser(prog="merge_cdc")
    parser.add_argument("--table", required=True, choices=[source.table for source in CDC_SOURCES])
    add_mode(parser)
    namespace = parser.parse_args(argv)
    return MergeCdcConfig(table=namespace.table, mode=namespace.mode)
