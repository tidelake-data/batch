"""잡의 인자. 잘못된 인자는 Spark를 띄우기 전에 거절한다(design "장애 시 동작")."""

import datetime as dt

import pytest

from tidelake_batch import tables
from tidelake_batch.jobs.compact_table.config import parse as compact
from tidelake_batch.jobs.expire_snapshots.config import parse as expire
from tidelake_batch.jobs.merge_cdc.config import parse as merge
from tidelake_batch.jobs.rebuild_gold.config import parse as gold
from tidelake_batch.jobs.rebuild_silver.config import parse as silver
from tidelake_batch.jobs.rollback_table.config import parse as rollback
from tidelake_batch.model import DayRange, Mode

DAY = ["--start", "2026-12-27", "--end", "2026-12-28"]


def test_rebuild_silver_reads_the_interval_mode_and_limits() -> None:
    config = silver([*DAY, "--mode", "replace"], {"DEDUP_PERIOD_SECONDS": "7200"})

    assert config.days == DayRange(dt.date(2026, 12, 27), dt.date(2026, 12, 28))
    assert config.mode is Mode.REPLACE
    assert (config.limits.future_tolerance_seconds, config.limits.dedup_period_seconds) == (
        300,
        7200,
    )


def test_rebuild_jobs_verify_by_default() -> None:
    assert silver(DAY, {}).mode is Mode.VERIFY
    assert gold(DAY).mode is Mode.VERIFY


@pytest.mark.parametrize(
    "argv",
    [
        ["--start", "2026-12-28", "--end", "2026-12-27"],
        ["--start", "2026-12-27T06:00:00+00:00", "--end", "2026-12-28"],
        [*DAY, "--mode", "overwrite"],
    ],
)
def test_rebuild_jobs_reject_intervals_off_the_day_and_unknown_modes(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exited:
        gold(argv)

    assert exited.value.code == 2


def test_rebuild_silver_rejects_a_limit_that_is_not_a_positive_number() -> None:
    with pytest.raises(SystemExit):
        silver(DAY, {"FUTURE_TOLERANCE_SECONDS": "-5"})


def test_merge_cdc_accepts_only_the_contract_sources() -> None:
    assert merge(["--table", "orders"]).table == "orders"
    with pytest.raises(SystemExit):
        merge(["--table", "payments"])


def test_compact_reads_the_table_and_the_closing_day() -> None:
    config = compact(["--table", "gold.session_funnel", "--before", "2026-12-28"])

    assert config.table == tables.GOLD["gold.session_funnel"]
    assert config.before == dt.date(2026, 12, 28)
    assert compact(["--table", "silver.products"]).before is None


def test_batch_r10_maintenance_jobs_accept_the_category_table() -> None:
    """[BATCH-R10] 컴팩션, 만료, 되돌리기가 gold.category_activity_1m을 인자로 받는다."""
    name = "gold.category_activity_1m"

    compacted = compact(["--table", name, "--before", "2026-12-28"])
    expired = expire(["--table", name, "--older-than", "2026-12-20", "--retain-last", "20"])
    rolled_back = rollback(["--table", name, "--snapshot-id", "1"])

    assert [config.table.qualified for config in (compacted, expired, rolled_back)] == [name] * 3
    assert compacted.table.time_column == "window_start"


def test_maintenance_jobs_reject_unknown_tables() -> None:
    with pytest.raises(SystemExit):
        compact(["--table", "gold.unknown"])


def test_batch_r13_expiry_rejects_keeping_fewer_than_ten_snapshots() -> None:
    """[BATCH-R13] N이 하한(10)보다 작은 값은 잡의 인자에서 거절한다."""
    base = ["--table", "silver.products", "--older-than", "2026-12-20"]

    with pytest.raises(SystemExit):
        expire([*base, "--retain-last", "9"])
    assert expire([*base, "--retain-last", "10"]).retain_last == 10


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-12-20", dt.datetime(2026, 12, 20, tzinfo=dt.UTC)),
        ("2026-12-20T09:00:00+09:00", dt.datetime(2026, 12, 20, tzinfo=dt.UTC)),
    ],
)
def test_expiry_reads_dates_and_zoned_times_as_utc(text: str, expected: dt.datetime) -> None:
    config = expire(["--table", "silver.products", "--older-than", text, "--retain-last", "20"])

    assert config.older_than == expected


@pytest.mark.parametrize("text", ["2026-12-20T09:00:00", "last week"])
def test_expiry_rejects_times_without_a_zone(text: str) -> None:
    with pytest.raises(SystemExit):
        expire(["--table", "silver.products", "--older-than", text, "--retain-last", "20"])


def test_rollback_reads_the_snapshot() -> None:
    config = rollback(["--table", "silver.behavior_events", "--snapshot-id", "123"])

    assert (config.table, config.snapshot_id) == (tables.SILVER_EVENTS, 123)
