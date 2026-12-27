"""진입점: uv run python -m tidelake_batch.jobs.rebuild_gold --start D --end D+1 [--mode replace]"""

import logging
import os
import sys

from tidelake_batch.jobs.launch import launch
from tidelake_batch.jobs.rebuild_gold.config import parse
from tidelake_batch.jobs.rebuild_gold.job import JOB, run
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
