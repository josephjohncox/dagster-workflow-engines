"""The step fence stays with the compute process, not the helper."""

import fcntl
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from dagster import DagsterInstance, job, op
from dagster_workflow_engines.runtime import plan_tick, prepare_job, run_request
from dagster_workflow_engines.step_process import _fence_path, run_owned_step


@op
def linger() -> int:
    Path(os.environ["FENCE_MARKER"]).write_text("ran")
    time.sleep(float(os.environ.get("FENCE_SLEEP_SECONDS", "30")))
    return 1


@job
def linger_job():
    linger()


def _args_for(instance: DagsterInstance, run_id: str) -> str:
    frontier = plan_tick(run_request(instance, run_id))
    assert frontier["status"] == "STARTED"
    assert len(frontier["steps"]) == 1
    return frontier["steps"][0]["args"]


def _spawn_helper(fence: Path, payload: Path, read_fd: int) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "dagster_workflow_engines.step_process"],
        env={
            **os.environ,
            "STEP_FENCE": str(fence),
            "STEP_ARGS_PATH": str(payload),
            "STEP_PARENT_FD": str(read_fd),
        },
        pass_fds=(read_fd,),
        start_new_session=True,
    )


def test_parent_eof_after_the_lock_does_not_start_dagster(tmp_path, monkeypatch):
    marker = tmp_path / "ran"
    monkeypatch.setenv("FENCE_MARKER", str(marker))
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run = prepare_job(instance, linger_job)
        encoded = _args_for(instance, run.run_id)
        fence = _fence_path(str(tmp_path / "dagster"), run.run_id, "linger")
        fence.parent.mkdir(parents=True, exist_ok=True)
        held = fence.open("a+")
        fcntl.flock(held.fileno(), fcntl.LOCK_EX)
        payload = fence.parent / f"{fence.name}.eof.args"
        payload.write_text(encoded)
        read_fd, write_fd = os.pipe()
        os.set_inheritable(read_fd, True)
        child = _spawn_helper(fence, payload, read_fd)
        os.close(read_fd)
        os.close(write_fd)
        time.sleep(0.4)
        fcntl.flock(held.fileno(), fcntl.LOCK_UN)
        held.close()
        assert child.wait(timeout=20) == 0
    assert not marker.exists()
    assert not payload.exists()


def test_helper_death_leaves_the_fence_on_the_compute_process(tmp_path, monkeypatch):
    marker = tmp_path / "ran"
    monkeypatch.setenv("FENCE_MARKER", str(marker))
    monkeypatch.setenv("FENCE_SLEEP_SECONDS", "30")
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run = prepare_job(instance, linger_job)
        encoded = _args_for(instance, run.run_id)
        root = str(tmp_path / "dagster")
        fence = _fence_path(root, run.run_id, "linger")
        error: list[BaseException] = []

        def launch() -> None:
            try:
                run_owned_step(root, run.run_id, "linger", encoded)
            except BaseException as exc:
                error.append(exc)

        worker = threading.Thread(target=launch)
        worker.start()
        deadline = time.time() + 20
        while time.time() < deadline and not marker.exists():
            time.sleep(0.1)
        assert marker.exists()
        helper = subprocess.check_output(["pgrep", "-f", "dagster_workflow_engines.step_process"])
        helper_pid = int(helper.splitlines()[0])
        dagster = subprocess.check_output(["pgrep", "-P", str(helper_pid)])
        dagster_pid = int(dagster.splitlines()[0])
        os.kill(helper_pid, signal.SIGKILL)
        probe = fence.open("a+")
        try:
            try:
                fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                blocked = True
            else:
                blocked = False
                fcntl.flock(probe.fileno(), fcntl.LOCK_UN)
            assert blocked
        finally:
            probe.close()
            os.kill(dagster_pid, signal.SIGKILL)
        worker.join(timeout=20)
    assert len(error) == 1
    assert isinstance(error[0], subprocess.CalledProcessError)
    assert error[0].returncode == -9
