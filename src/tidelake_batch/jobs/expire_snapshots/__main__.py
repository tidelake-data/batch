"""진입점: uv run python -m tidelake_batch.jobs.expire_snapshots

인자: --table T --older-than D --retain-last N
"""

import logging
import os
import sys

from tidelake_batch.jobs.expire_snapshots.config import parse
from tidelake_batch.jobs.expire_snapshots.job import JOB, run
from tidelake_batch.jobs.launch import launch
from tidelake_batch.session import open_session


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    config = parse(sys.argv[1:])
    return launch(
        JOB,
        lambda spark: run(spark, config),
        env=os.environ,
        out=sys.stdout,
        open_session=open_session,
    )


if __name__ == "__main__":
    sys.exit(main())
