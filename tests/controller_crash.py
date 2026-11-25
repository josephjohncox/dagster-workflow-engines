"""Kill the submitting process while a real external workflow is still running."""

import json
import os
import subprocess
import sys
import time

from dagster import DagsterInstance
from dagster_workflow_engines.core import Execution, Status, Submission

from tests.results import result_object

SCRIPT = """
import json
import os
import threading
from dataclasses import asdict
from pathlib import Path
from dagster import DagsterInstance
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Submission
from dagster_workflow_engines.runtime import prepare_job, run_request
from examples.jobs import slow_job

config = json.loads(os.environ["CRASH_TEST_CONFIG"])
home = Path(os.environ["CRASH_TEST_HOME"])
home.mkdir()
instance = DagsterInstance.local_temp(str(home))
run = prepare_job(instance, slow_job)
request = run_request(instance, run.run_id)
coordinator = coordinator_from_config(config)
submission = Submission("dagster.pushdown.v1", request, config["queue"])
key = "dagster:run:" + run.run_id
execution = coordinator.submit(key, submission)
ready = Path(os.environ["CRASH_TEST_READY"])
temporary = ready.with_suffix(".pending")
temporary.write_text(json.dumps({
    "execution": asdict(execution), "submission": submission.to_wire(),
    "request": request, "key": key,
}))
os.replace(temporary, ready)
threading.Event().wait()
"""


def check_controller_crash(coordinator, config, tmp_path):
    ready = tmp_path / "controller-ready.json"
    environment = {
        **os.environ,
        "CRASH_TEST_CONFIG": json.dumps(config),
        "CRASH_TEST_HOME": str(tmp_path / "controller-dagster"),
        "CRASH_TEST_READY": str(ready),
    }
    with (tmp_path / "controller.log").open("w") as log:
        child = subprocess.Popen(
            [sys.executable, "-c", SCRIPT], env=environment, stdout=log, stderr=log
        )
        try:
            deadline = time.monotonic() + 30
            while not ready.exists():
                if child.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError(
                        "Submission child failed to become ready; inspect controller.log"
                    )
                time.sleep(0.02)
            info = json.loads(ready.read_text())
            execution = Execution(**info["execution"])
            assert coordinator.engine.status(execution.execution_id) in {
                Status.PENDING,
                Status.RUNNING,
            }
            child.kill()
            child.wait(timeout=10)
            assert child.returncode != 0
            assert (
                result_object(coordinator.wait(execution, timeout=40, interval=0.1))["status"]
                == "SUCCESS"
            )
            # Recovery reads the same binding, never launches a replacement.
            assert coordinator.submit(info["key"], Submission(**info["submission"])) == execution
            from dagster._core.instance.ref import InstanceRef
            from dagster._serdes import deserialize_value

            reference = deserialize_value(info["request"]["instance_ref"], InstanceRef)
            with DagsterInstance.from_ref(reference) as instance:
                events = [
                    entry.dagster_event for entry in instance.all_logs(info["request"]["run_id"])
                ]
                assert sum(e is not None and e.is_step_start for e in events) == 2
                assert sum(e is not None and e.is_step_success for e in events) == 2
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
