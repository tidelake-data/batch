"""잡의 진입 조립: 결과 줄을 내고, 대조 실패나 잡의 예외는 0이 아닌 코드로 끝난다(BATCH-R4)."""

import io
from dataclasses import dataclass, field

import pytest

from tests.test_config import ENV
from tidelake_batch.config import CatalogSettings
from tidelake_batch.jobs.launch import launch


@dataclass
class FakeSession:
    stopped: bool = False

    def stop(self) -> None:
        self.stopped = True


@dataclass(frozen=True)
class Outcome:
    ok: bool
    text: str = "job=x"

    def line(self) -> str:
        return self.text


@dataclass
class Opener:
    session: FakeSession = field(default_factory=FakeSession)
    opened_for: list[str] = field(default_factory=list)

    def __call__(self, settings: CatalogSettings, job: str) -> FakeSession:
        self.opened_for.append(job)
        return self.session


def test_batch_r4_a_failed_verification_exits_non_zero_after_printing_the_line() -> None:
    """[BATCH-R4] 대조에서 다른 행이 있으면 결과 줄을 내고 종료 코드가 0이 아니다."""
    out, opener = io.StringIO(), Opener()

    code = launch(
        "rebuild_silver",
        lambda _: [Outcome(ok=False, text="job=rebuild_silver differing=1")],
        env=ENV,
        out=out,
        open_session=opener,
    )

    assert code != 0
    assert out.getvalue() == "job=rebuild_silver differing=1\n"
    assert opener.session.stopped


def test_batch_r4_a_clean_verification_exits_zero() -> None:
    """[BATCH-R4] 다른 행이 없으면 종료 코드 0이다."""
    out, opener = io.StringIO(), Opener()

    code = launch(
        "rebuild_gold",
        lambda _: [Outcome(ok=True, text="a"), Outcome(ok=True, text="b")],
        env=ENV,
        out=out,
        open_session=opener,
    )

    assert code == 0
    assert out.getvalue() == "a\nb\n"
    assert opener.opened_for == ["rebuild_gold"]


def test_launch_logs_and_fails_when_the_job_raises(caplog: pytest.LogCaptureFixture) -> None:
    """잡이 예외로 끝나면 기록하고 종료 코드 1로 끝난다. 세션은 닫는다."""
    opener = Opener()

    def broken(_: FakeSession) -> list[Outcome]:
        raise RuntimeError("commit rejected")

    code = launch("rebuild_silver", broken, env=ENV, out=io.StringIO(), open_session=opener)

    assert code == 1
    assert "rebuild_silver failed" in caplog.text
    assert opener.session.stopped
