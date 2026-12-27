"""잡의 진입 조립. 접속 설정을 읽고 세션을 열어 잡을 돌린 뒤 결과 줄과 종료 코드를 정한다.

세션을 여는 함수를 받는 것은 테스트가 실제 카탈로그 없이 이 흐름을 검증하게 하려는 것이다.
"""

import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Protocol, TextIO

from tidelake_batch.config import CatalogSettings

logger = logging.getLogger(__name__)


class Outcome(Protocol):
    @property
    def ok(self) -> bool: ...

    def line(self) -> str: ...


class Stoppable(Protocol):
    def stop(self) -> None: ...


def launch[S: Stoppable](
    job: str,
    run: Callable[[S], Sequence[Outcome]],
    *,
    env: Mapping[str, str],
    out: TextIO,
    open_session: Callable[[CatalogSettings, str], S],
) -> int:
    """잡을 돌려 결과마다 한 줄을 쓴다. 실패한 결과가 하나라도 있거나 잡이 죽으면 1이다."""
    settings = CatalogSettings.from_env(env)
    session = open_session(settings, job)
    try:
        outcomes = run(session)
    except Exception:
        # 진입점의 경계다. 교체의 동시 커밋 거부(BATCH-R7)도 여기서 실패로 끝난다.
        logger.exception("%s failed", job, extra={"job": job})
        return 1
    finally:
        session.stop()
    for outcome in outcomes:
        out.write(outcome.line() + "\n")
        logger.info("%s", outcome.line(), extra={"job": job})
    return 0 if all(outcome.ok for outcome in outcomes) else 1
