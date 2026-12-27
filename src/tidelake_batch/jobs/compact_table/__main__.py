"""진입점: uv run python -m tidelake_batch.jobs.compact_table --table T [--before D]"""

import logging
import os
import sys

from tidelake_batch.jobs.compact_table.config import parse
from tidelake_batch.jobs.compact_table.job import JOB, run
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
