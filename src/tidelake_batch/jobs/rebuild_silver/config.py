"""rebuild_silver의 인자와 설정."""

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from tidelake_batch.jobs.args import add_days, add_mode, days_from
from tidelake_batch.jobs.rebuild_silver.transform import Limits
from tidelake_batch.model import DayRange, Mode

# streaming의 silver 잡과 같은 기본값이다(SILVER.md).
# 어긋나면 실제 클러스터의 대조(BATCH-R8)가 실패한다.
DEFAULT_FUTURE_TOLERANCE_SECONDS = 300
DEFAULT_DEDUP_PERIOD_SECONDS = 3600


@dataclass(frozen=True, slots=True)
class RebuildSilverConfig:
    days: DayRange
    mode: Mode
    limits: Limits


def _seconds(
    parser: argparse.ArgumentParser, env: Mapping[str, str], name: str, default: int
) -> int:
    text = env.get(name)
    if text is None:
        return default
    if not text.isdigit() or int(text) <= 0:
        parser.error(f"{name} must be a positive number of seconds: {text!r}")
    return int(text)


def parse(argv: Sequence[str], env: Mapping[str, str]) -> RebuildSilverConfig:
    parser = argparse.ArgumentParser(prog="rebuild_silver")
    add_days(parser)
    add_mode(parser)
    namespace = parser.parse_args(argv)
    limits = Limits(
        future_tolerance_seconds=_seconds(
            parser, env, "FUTURE_TOLERANCE_SECONDS", DEFAULT_FUTURE_TOLERANCE_SECONDS
        ),
        dedup_period_seconds=_seconds(
            parser, env, "DEDUP_PERIOD_SECONDS", DEFAULT_DEDUP_PERIOD_SECONDS
        ),
    )
    return RebuildSilverConfig(
        days=days_from(parser, namespace), mode=namespace.mode, limits=limits
    )
