"""rebuild_gold의 인자."""

import argparse
from collections.abc import Sequence
from dataclasses import dataclass

from tidelake_batch.jobs.args import add_days, add_mode, days_from
from tidelake_batch.model import DayRange, Mode


@dataclass(frozen=True, slots=True)
class RebuildGoldConfig:
    days: DayRange
    mode: Mode


def parse(argv: Sequence[str]) -> RebuildGoldConfig:
    parser = argparse.ArgumentParser(prog="rebuild_gold")
    add_days(parser)
    add_mode(parser)
    namespace = parser.parse_args(argv)
    return RebuildGoldConfig(days=days_from(parser, namespace), mode=namespace.mode)
