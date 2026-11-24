"""One step that records overlap and then waits."""

import os
from pathlib import Path

from dagster import job, op

from tests.crashlib import barrier


@op
def linger() -> int:
    root = Path(os.environ["LIVENESS_DIR"])
    holders = root / "holders"
    holders.mkdir(parents=True, exist_ok=True)
    token = holders / str(os.getpid())
    token.write_text("1")
    try:
        live = []
        for path in holders.iterdir():
            try:
                pid = int(path.name)
            except ValueError:
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                path.unlink(missing_ok=True)
                continue
            live.append(pid)
        if len(live) > 1:
            (root / "OVERLAP").write_text("1")
        barrier(root, "entered")
    finally:
        token.unlink(missing_ok=True)
    return 1


@job
def linger_job():
    linger()
