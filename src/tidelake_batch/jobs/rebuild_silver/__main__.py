"""진입점: uv run python -m tidelake_batch.jobs.rebuild_silver --start D --end D+1 [--mode M]"""

import logging
import os
import sys

from tidelake_batch.jobs.launch import launch
from tidelake_batch.jobs.rebuild_silver.config import parse
from tidelake_batch.jobs.rebuild_silver.job import JOB, run
from tidelake_batch.session import open_session


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    config = parse(sys.argv[1:], os.environ)
    return launch(
        JOB,
        lambda spark: run(spark, config),
        env=os.environ,
        out=sys.stdout,
        open_session=open_session,
    )


if __name__ == "__main__":
    sys.exit(main())
