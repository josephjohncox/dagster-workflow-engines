"""Exercise the real Dagster queue/daemon and kill it during dynamic pushdown.

No test writes terminal Dagster events. Only user-code barriers coordinate the
kill; the independent workflow worker must finish the graph and reverse wait.
"""

import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from contextlib import ExitStack, suppress
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from dagster import DagsterInstance
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Submission

from tests.results import result_object

pytestmark = [pytest.mark.integration]

TARGET_MODULE = """
import os
import time
from pathlib import Path
from dagster import Definitions, DynamicOut, DynamicOutput, job, op
from dagster_workflow_engines.triggers import Target

@op(out=DynamicOut(int))
def emit():
    yield DynamicOutput(1, mapping_key="a")
    yield DynamicOutput(2, mapping_key="b")

@op
def barrier_double(n: int) -> int:
    root = Path(os.environ["DAEMON_E2E_BARRIERS"])
    (root / f"ready-{n}").touch()
    deadline = time.monotonic() + 90
    while not (root / "release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("Test controller never released the dynamic step barrier")
        time.sleep(0.02)
    return n * 2

@op
def total(values: list[int]) -> int:
    return sum(values)

@job
def daemon_e2e_job():
    total(emit().map(barrier_double).collect())

TARGETS = {"dynamic": Target(daemon_e2e_job, "daemon-e2e")}
defs = Definitions(jobs=[daemon_e2e_job])
"""


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _stop_group(process: subprocess.Popen) -> None:
    # Every child starts its own session. Stop its descendants too, never a
    # caller-owned shell/session or another test's server.
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGTERM)
    with suppress(subprocess.TimeoutExpired):
        process.wait(timeout=15)
    with suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGKILL)
    process.wait(timeout=10)


def _wait_for(predicate, processes, *, timeout=90):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return
        if any(process.poll() is not None for process in processes):
            pytest.fail("A managed service exited early; inspect the test's service logs")
        if time.monotonic() >= deadline:
            pytest.fail("Managed service readiness/barrier deadline expired; inspect service logs")
        time.sleep(0.05)


def _tcp_ready(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return True
    except OSError:
        return False


def _dagster_ready(port: int) -> bool:
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/server_info", timeout=0.5
        ) as response:
            return response.status == 200
    except (OSError, urllib.error.URLError):
        return False


@pytest.mark.parametrize(
    "backend",
    [
        pytest.param("temporal", marks=pytest.mark.temporal),
        pytest.param("dbos", marks=pytest.mark.dbos),
    ],
)
def test_real_daemon_loss_preserves_dynamic_pushdown_and_reverse_wait(tmp_path, backend):
    if os.name != "posix":
        pytest.skip("This service-lifecycle harness requires POSIX process groups")
    if backend == "temporal" and not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1")
    if backend == "dbos" and not (
        os.getenv("RUN_DBOS_LOCAL") or os.getenv("DBOS_TEST_DATABASE_URL")
    ):
        pytest.skip("Set RUN_DBOS_LOCAL=1 or DBOS_TEST_DATABASE_URL")

    home = tmp_path / "dagster"
    home.mkdir()
    barriers = tmp_path / "barriers"
    barriers.mkdir()
    modules = tmp_path / "modules"
    modules.mkdir()
    (modules / "daemon_e2e_targets.py").write_text(TARGET_MODULE)
    workspace = tmp_path / "workspace.yaml"
    workspace.write_text(
        yaml.safe_dump(
            {
                "load_from": [
                    {
                        "python_module": {
                            "module_name": "daemon_e2e_targets",
                            "location_name": "daemon-e2e",
                            "working_directory": str(modules),
                        }
                    }
                ]
            }
        )
    )
    queue = "daemon-e2e-" + uuid4().hex
    deployment = "e2e-" + uuid4().hex
    temporal_port, dagster_port = _free_port(), _free_port()
    database_url = f"sqlite:///{tmp_path}/bindings.db"
    dbos_url = os.getenv("DBOS_TEST_DATABASE_URL", f"sqlite:///{tmp_path}/dbos.sqlite")
    environment = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": os.pathsep.join([str(modules), str(Path.cwd()), os.getenv("PYTHONPATH", "")]),
        "DAGSTER_HOME": str(home),
        "WORKFLOW_DATABASE_URL": database_url,
        "WORKFLOW_DEPLOYMENT": deployment,
        "TEMPORAL_ADDRESS": f"127.0.0.1:{temporal_port}",
        "TEMPORAL_NAMESPACE": "default",
        "DBOS_DATABASE_URL": dbos_url,
        "DAEMON_E2E_BARRIERS": str(barriers),
    }
    launcher_config = {
        "backend": backend,
        "queue": queue,
        "deployment": deployment,
        "database_url": {"env": "WORKFLOW_DATABASE_URL"},
        "address": {"env": "TEMPORAL_ADDRESS"},
        "dbos_database_url": {"env": "DBOS_DATABASE_URL"},
    }
    (home / "dagster.yaml").write_text(
        yaml.safe_dump(
            {
                "telemetry": {"enabled": False},
                "run_coordinator": {
                    "module": "dagster._core.run_coordinator",
                    "class": "QueuedRunCoordinator",
                },
                "run_launcher": {
                    "module": "dagster_workflow_engines.adapters",
                    "class": "DurableRunLauncher",
                    "config": launcher_config,
                },
            }
        )
    )
    # Resolve environment references for the observer instance too. Do not put
    # plaintext engine credentials into serialized Dagster launcher settings.
    from unittest.mock import patch

    with patch.dict(os.environ, environment), ExitStack() as stack:
        # Bootstrap Dagster-owned SQLite schemas once before concurrent service
        # startup; the crash test is not a test of upstream first-install DDL.
        with DagsterInstance.get() as bootstrap:
            assert bootstrap.is_persistent
        services = []

        def start(name, command):
            log = stack.enter_context((tmp_path / f"{name}.log").open("w"))
            process = subprocess.Popen(
                command, env=environment, stdout=log, stderr=log, start_new_session=True
            )
            services.append(process)
            stack.callback(_stop_group, process)
            return process

        if backend == "temporal":
            temporal = shutil.which("temporal")
            assert temporal is not None
            start(
                "temporal",
                [
                    temporal,
                    "server",
                    "start-dev",
                    "--ip",
                    "127.0.0.1",
                    "--port",
                    str(temporal_port),
                    "--headless",
                    "--db-filename",
                    str(tmp_path / "temporal.db"),
                ],
            )
            _wait_for(lambda: _tcp_ready(temporal_port), services)
        start(
            "worker",
            [
                sys.executable,
                "-m",
                "dagster_workflow_engines",
                "worker",
                "--backend",
                backend,
                "--queue",
                queue,
                "--targets-module",
                "daemon_e2e_targets",
            ],
        )
        daemon = start(
            "dagster",
            [
                sys.executable,
                "-m",
                "dagster",
                "dev",
                "-w",
                str(workspace),
                "--host",
                "127.0.0.1",
                "--port",
                str(dagster_port),
            ],
        )
        _wait_for(lambda: _dagster_ready(dagster_port), services)
        coordinator = coordinator_from_config(
            {
                "backend": backend,
                "queue": queue,
                "deployment": deployment,
                "database_url": database_url,
                "address": environment["TEMPORAL_ADDRESS"],
                "dbos_database_url": dbos_url,
            }
        )
        stack.callback(coordinator.close)
        try:
            request = {"target": "dynamic", "submission_key": uuid4().hex, "wait": True}
            submission = Submission("dagster.trigger.v1", request, queue)
            parent = coordinator.submit("parent-" + request["submission_key"], submission)
            _wait_for(
                lambda: (barriers / "ready-1").exists() and (barriers / "ready-2").exists(),
                services,
            )
            # Both dynamic children are executing in the independent worker.
            # Kill the real daemon, UI, and code-server process group, then let
            # those children finish and require the downstream collect to run.
            os.killpg(daemon.pid, signal.SIGKILL)
            daemon.wait(timeout=10)
            (barriers / "release").touch()
            result = result_object(coordinator.wait(parent, timeout=90, interval=0.2))
            assert result["status"] == "SUCCESS"
            from dagster._core.instance.ref import InstanceRef

            with DagsterInstance.from_ref(InstanceRef.from_dir(str(home))) as instance:
                run = instance.get_run_by_id(str(result["run_id"]))
                assert run is not None and run.is_success
                events = [entry.dagster_event for entry in instance.all_logs(run.run_id)]
                started = [
                    event.step_key for event in events if event is not None and event.is_step_start
                ]
                succeeded = [
                    event.step_key
                    for event in events
                    if event is not None and event.is_step_success
                ]
                expected = {"emit", "barrier_double[a]", "barrier_double[b]", "total"}
                assert set(started) == expected and len(started) == len(expected)
                assert set(succeeded) == expected and len(succeeded) == len(expected)
                assert run.tags["durable/execution_id"] != parent.execution_id
            assert coordinator.submit("parent-" + request["submission_key"], submission) == parent
        finally:
            (barriers / "release").touch()
