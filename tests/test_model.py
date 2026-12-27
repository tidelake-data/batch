"""처리 구간은 날짜 단위만 받는다(design "구간은 날짜 단위만 받는다")."""

import datetime as dt

import pytest

from tidelake_batch.model import DayRange, InvalidRangeError, parse_day


@pytest.mark.parametrize(
    "text",
    ["2026-12-27", "2026-12-27T00:00:00+00:00", "2026-12-27T00:00:00Z"],
)
def test_parse_day_accepts_dates_and_utc_midnights(text: str) -> None:
    assert parse_day(text) == dt.date(2026, 12, 27)


@pytest.mark.parametrize(
    "text",
    ["2026-12-27T01:00:00+00:00", "2026-12-27T00:00:00+09:00", "2026-12-27T00:00:00", "yesterday"],
)
def test_parse_day_rejects_times_that_are_not_utc_midnight(text: str) -> None:
    with pytest.raises(InvalidRangeError):
        parse_day(text)


def test_day_range_rejects_an_end_that_is_not_after_the_start() -> None:
    with pytest.raises(InvalidRangeError):
        DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 27))


def test_day_range_bounds_are_utc_midnights() -> None:
    days = DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))

    assert days.lower == dt.datetime(2026, 12, 27, tzinfo=dt.UTC)
    assert days.upper == dt.datetime(2026, 12, 28, tzinfo=dt.UTC)
