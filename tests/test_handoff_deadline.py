"""The native handoff harness must fail and reap its client on a regression."""

import os
import sys
import time

import pytest

from tests.handoff import HandoffTimeout, _run_bounded


def test_handoff_client_deadline_reaps_owned_process(tmp_path):
    marker = tmp_path / "client.pid"
    script = (
        "import os,time; from pathlib import Path; "
        "Path(os.environ['CLIENT_PID_FILE']).write_text(str(os.getpid())); time.sleep(60)"
    )
    started = time.monotonic()
    with pytest.raises(HandoffTimeout):
        _run_bounded(
            [sys.executable, "-c", script],
            {**os.environ, "CLIENT_PID_FILE": str(marker)},
            tmp_path / "client.log",
            0.8,
        )
    assert time.monotonic() - started < 5
    assert marker.is_file(), "The client must have reached its blocking body"
    pid = int(marker.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
