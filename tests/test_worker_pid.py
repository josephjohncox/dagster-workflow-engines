"""Killing only the worker PID must stop its Dagster step child."""

import os
import signal
import subprocess
import sys
import time
from uuid import uuid4

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.runtime import plan_tick, prepare_job, run_request

from tests.crashlib import release
from tests.liveness_job import linger_job
from tests.results import result_object

pytestmark = pytest.mark.integration


def _descendants(pid: int) -> list[int]:
    try:
        output = subprocess.check_output(["pgrep", "-P", str(pid)], text=True)
    except subprocess.CalledProcessError:
        return []
    children = [int(line) for line in output.split() if line.strip()]
    found = list(children)
    for child in children:
        found.extend(_descendants(child))
    return found


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_killing_only_the_step_parent_stops_the_dagster_child(tmp_path):
    if os.name != "posix":
        pytest.skip("POSIX process and pipe semantics are required")
    root = tmp_path / "live"
    root.mkdir()
    os.environ["LIVENESS_DIR"] = str(root)
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run = prepare_job(instance, linger_job)
        request = run_request(instance, run.run_id)
        tick = plan_tick(request)
        assert len(tick["steps"]) == 1
        script = tmp_path / "parent.py"
        script.write_text(
            "import json, os\n"
            "from dagster_workflow_engines.runtime import execute_step\n"
            "execute_step(json.loads(os.environ['STEP_REQUEST']))\n"
        )
        log = tmp_path / "parent.log"
        parent = subprocess.Popen(
            [sys.executable, str(script)],
            env={**os.environ, "STEP_REQUEST": __import__("json").dumps(tick["steps"][0])},
            stdout=log.open("w"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 40
            while not (root / "entered.ready").exists():
                if parent.poll() is not None or time.monotonic() >= deadline:
                    raise AssertionError(log.read_text(errors="replace"))
                time.sleep(0.05)
            children = _descendants(parent.pid)
            assert children
            os.kill(parent.pid, signal.SIGKILL)
            parent.wait(timeout=10)
            gone = time.monotonic() + 15
            while time.monotonic() < gone:
                if not any(_alive(pid) for pid in children):
                    break
                time.sleep(0.05)
            else:
                raise AssertionError(f"orphaned step processes still alive: {children}")
        finally:
            if parent.poll() is None:
                os.kill(parent.pid, signal.SIGKILL)
                parent.wait(timeout=10)
            release(root, "entered")
        assert not (root / "OVERLAP").exists()
        # A killed op does not run its cleanup. The process itself must be gone.
        assert not any(_alive(pid) for pid in children)


def test_killing_only_the_temporal_worker_pid_stops_its_step_child(tmp_path):
    """The SDK worker PID, not its process group, is the kill target."""
    if os.name != "posix":
        pytest.skip("POSIX process and pipe semantics are required")
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    import shutil

    from dagster_workflow_engines.adapters import coordinator_from_config
    from dagster_workflow_engines.core import Submission
    from temporalio.testing import WorkflowEnvironment

    from tests.crashlib import child_env, kill_group, open_logged_process, wait_ready

    binary = shutil.which("temporal")
    assert binary is not None
    root = tmp_path / "live"
    root.mkdir()
    os.environ["LIVENESS_DIR"] = str(root)

    async def scenario():
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            address = env.client.service_client.config.target_host
            queue = "pid-" + uuid4().hex
            config = {
                "backend": "temporal",
                "database_url": f"sqlite:///{tmp_path}/bindings.db",
                "address": address,
                "namespace": "default",
                "queue": queue,
            }
            worker = open_logged_process(
                [sys.executable, "-m", "tests.restart_worker"],
                child_env(
                    {
                        "RESTART_BARRIER_DIR": str(tmp_path / "worker-a"),
                        "RESTART_BACKEND": "temporal",
                        "RESTART_QUEUE": queue,
                        "RESTART_ADDRESS": address,
                        "RESTART_DBOS_URL": "",
                        "RESTART_APP_NAME": "pid-" + uuid4().hex,
                        "LIVENESS_DIR": str(root),
                    }
                ),
                tmp_path / "worker-a.log",
            )
            try:
                wait_ready(tmp_path / "worker-a", "worker-ready", timeout=60)
                home = tmp_path / "dagster"
                home.mkdir()
                instance = DagsterInstance.local_temp(str(home))
                run = prepare_job(instance, linger_job)
                request = run_request(instance, run.run_id)
                coordinator = coordinator_from_config(config)
                execution = coordinator.submit(
                    f"dagster:run:{run.run_id}",
                    Submission("dagster.pushdown.v1", request, queue),
                )
                wait_ready(root, "entered", timeout=60)
                children = _descendants(worker.pid)
                assert children
                os.kill(worker.pid, signal.SIGKILL)
                worker.wait(timeout=10)
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    if not any(_alive(pid) for pid in children):
                        break
                    time.sleep(0.05)
                else:
                    raise AssertionError(f"orphaned step processes still alive: {children}")
                release(root, "entered")
                restarted = open_logged_process(
                    [sys.executable, "-m", "tests.restart_worker"],
                    child_env(
                        {
                            "RESTART_BARRIER_DIR": str(tmp_path / "worker-b"),
                            "RESTART_BACKEND": "temporal",
                            "RESTART_QUEUE": queue,
                            "RESTART_ADDRESS": address,
                            "RESTART_DBOS_URL": "",
                            "RESTART_APP_NAME": "pid-" + uuid4().hex,
                            "LIVENESS_DIR": str(root),
                        }
                    ),
                    tmp_path / "worker-b.log",
                )
                try:
                    wait_ready(tmp_path / "worker-b", "worker-ready", timeout=60)
                    assert (
                        result_object(coordinator.wait(execution, timeout=90, interval=0.2))[
                            "status"
                        ]
                        == "SUCCESS"
                    )
                    successes = [
                        entry.dagster_event.step_key
                        for entry in instance.all_logs(run.run_id)
                        if entry.dagster_event is not None and entry.dagster_event.is_step_success
                    ]
                    assert successes == ["linger"]
                    assert not (root / "OVERLAP").exists()
                finally:
                    kill_group(restarted)
                    coordinator.close()
                    instance.dispose()
            finally:
                if worker.poll() is None:
                    os.kill(worker.pid, signal.SIGKILL)
                    worker.wait(timeout=10)
                release(root, "entered")

    import asyncio

    asyncio.run(scenario())
