"""잡 여럿이 쓰는 값 객체. 처리 구간과 재처리 모드."""

import datetime as dt
import enum
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F


class InvalidRangeError(ValueError):
    """날짜에 맞지 않거나 끝이 시작보다 앞선 구간."""


class Mode(enum.StrEnum):
    """재처리 잡의 모드. 기본은 쓰지 않는 대조다."""

    VERIFY = "verify"
    REPLACE = "replace"


@dataclass(frozen=True, slots=True)
class DayRange:
    """UTC 날짜 구간 [start, end). 테이블이 일 단위로 나뉘어 있어 날짜 단위만 받는다."""

    start: dt.date
    end: dt.date

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise InvalidRangeError(f"end {self.end} must be after start {self.start}")

    @property
    def lower(self) -> dt.datetime:
        return dt.datetime.combine(self.start, dt.time(), tzinfo=dt.UTC)

    @property
    def upper(self) -> dt.datetime:
        return dt.datetime.combine(self.end, dt.time(), tzinfo=dt.UTC)


def parse_day(text: str) -> dt.date:
    """`YYYY-MM-DD`이나 UTC 자정의 ISO-8601 시각을 날짜로 읽는다. 자정이 아니면 거절한다.

    Airflow의 데이터 구간은 시각으로도 넘어온다. 날짜에 맞지 않는 구간은 파일 일부만 걸치는
    덮어쓰기를 만들므로 받지 않는다(design).
    """
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        pass
    try:
        moment = dt.datetime.fromisoformat(text)
    except ValueError as error:
        raise InvalidRangeError(f"not a date: {text!r}") from error
    if moment.tzinfo is None or moment.utcoffset() != dt.timedelta(0):
        raise InvalidRangeError(f"time must be UTC: {text!r}")
    if moment.time() != dt.time():
        raise InvalidRangeError(f"not at midnight: {text!r}")
    return moment.date()


def within(column: str, days: DayRange) -> Column:
    """시각 컬럼이 구간 안에 있는 행의 조건."""
    return (F.col(column) >= F.lit(days.lower)) & (F.col(column) < F.lit(days.upper))
