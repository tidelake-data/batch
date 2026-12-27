"""잡 여럿이 받는 인자. 잘못된 인자는 Spark를 띄우기 전에 거절한다(argparse가 종료 코드 2)."""

import argparse
import datetime as dt

from tidelake_batch import tables
from tidelake_batch.model import DayRange, InvalidRangeError, Mode, parse_day


def table(text: str) -> tables.Table:
    try:
        return tables.find(text)
    except tables.UnknownTableError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def add_table(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--table", type=table, required=True, help="<namespace>.<name>, 예: silver.products"
    )


def day(text: str) -> dt.date:
    try:
        return parse_day(text)
    except InvalidRangeError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def add_days(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--start", type=day, required=True, help="구간의 시작 날짜(UTC, 포함)")
    parser.add_argument("--end", type=day, required=True, help="구간의 끝 날짜(UTC, 제외)")


def add_mode(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--mode",
        type=Mode,
        choices=list(Mode),
        default=Mode.VERIFY,
        help="verify는 쓰지 않고 대조만 한다. replace는 대상 구간을 덮어쓴다",
    )


def days_from(parser: argparse.ArgumentParser, namespace: argparse.Namespace) -> DayRange:
    try:
        return DayRange(namespace.start, namespace.end)
    except InvalidRangeError as error:
        parser.error(str(error))
