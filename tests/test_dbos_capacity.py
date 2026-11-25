"""Bounded DBOS executor and control/compute queues.

The synthetic frontiers are the parent capacity probe: enough continuations to
deadlock a synchronous get_result chain on eight executor threads. The queue
cases use this project's registration and DBOSEngine policy, not a hand-built
single queue.
"""

import os
import sys
import textwrap
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from dagster import DagsterInstance
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Status, Submission
from dagster_workflow_engines.dbos import DBOSEngine, DBOSQueuePolicy, register_dbos_queues
from dagster_workflow_engines.dbos_triggers import configure_ingress
from dagster_workflow_engines.triggers import DagsterIngress, Target

from examples.jobs import static_job
from tests.crashlib import child_env, kill_group, open_logged_process
from tests.results import result_object

pytestmark = [pytest.mark.integration, pytest.mark.dbos]


def _dbos_urls(tmp_path: Path):
    urls = [("sqlite", f"sqlite:///{tmp_path}/dbos.sqlite")]
    postgres = os.getenv("DBOS_TEST_DATABASE_URL")
    if postgres:
        urls.append(("postgres", postgres))
    return urls


def _require_dbos() -> None:
    if not os.getenv("RUN_DBOS_LOCAL") and not os.getenv("DBOS_TEST_DATABASE_URL"):
        pytest.skip("Set RUN_DBOS_LOCAL=1 (SQLite) or DBOS_TEST_DATABASE_URL (PostgreSQL)")


def _threads_in_get_result() -> int:
    blocked = 0
    for thread in threading.enumerate():
        if not thread.name.startswith("dbos-executor-"):
            continue
        ident = thread.ident
        if ident is None:
            continue
        frame = sys._current_frames().get(ident)
        stack = []
        while frame is not None:
            stack.append(frame.f_code.co_name)
            frame = frame.f_back
        if "get_result" in stack or "_get_result" in stack:
            blocked += 1
    return blocked


def test_pushdown_crosses_continuations_under_eight_executor_threads(tmp_path, monkeypatch):
    _require_dbos()
    from dagster_workflow_engines import dbos_worker, runtime
    from dbos import DBOS

    counter = {"n": 0}
    lock = threading.Lock()

    def plan(_request):
        with lock:
            counter["n"] += 1
            number = counter["n"]
        if number > 28:
            return {"status": "SUCCESS", "steps": []}
        return {
            "status": "STARTED",
            "steps": [{"key": f"step-{number}", "attempt": 0, "args": "unused"}],
        }

    def execute(request):
        return {"key": request["key"]}

    monkeypatch.setattr(runtime, "plan_tick", plan)
    monkeypatch.setattr(runtime, "execute_step", execute)
    assert dbos_worker.dagster_pushdown is not None
    failures = []
    for kind, url in _dbos_urls(tmp_path):
        counter["n"] = 0
        DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=0)
        DBOS(
            config={
                "name": f"capacity-{kind}-{uuid4().hex}",
                "system_database_url": url,
                "enable_otlp": False,
                "max_executor_threads": 8,
            }
        )
        DBOS.launch()
        try:
            handle = DBOS.start_workflow(dbos_worker.dagster_pushdown, {"run_id": str(uuid4())})
            deadline = time.monotonic() + 20
            state = None
            while time.monotonic() < deadline:
                state = handle.get_status().status
                if state in {"SUCCESS", "ERROR", "CANCELLED"}:
                    break
                time.sleep(0.02)
            blocked = _threads_in_get_result()
            if not (counter["n"] >= 29 and state == "SUCCESS" and blocked == 0):
                failures.append(f"{kind}: ticks={counter['n']} state={state} blocked={blocked}")
        finally:
            DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=2)
    assert failures == []


def test_three_same_pool_steps_survive_admission_overflow(tmp_path, monkeypatch):
    _require_dbos()
    monkeypatch.setenv("POOL_HOLD_SECONDS", "6")
    from dagster_workflow_engines import dbos_worker
    from dagster_workflow_engines.dbos import apply_executor_admission, queue_policy_from_mapping
    from dagster_workflow_engines.runtime import prepare_job, run_request
    from dbos import DBOS

    from tests.heartbeat_jobs import three_pool_job

    policy = queue_policy_from_mapping({"queue": "jobs", "dbos_max_executor_threads": "2"})
    assert apply_executor_admission(policy) == 1
    (tmp_path / "dagster").mkdir()
    try:
        with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
            instance.event_log_storage.set_concurrency_slots("contention-pool", 1)
            run = prepare_job(instance, three_pool_job)
            request = run_request(instance, run.run_id)
            DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=0)
            DBOS(
                config={
                    "name": f"pool3-{uuid4().hex}",
                    "system_database_url": f"sqlite:///{tmp_path}/dbos.sqlite",
                    "enable_otlp": False,
                    "max_executor_threads": policy.max_executor_threads,
                }
            )
            DBOS.launch()
            try:
                handle = DBOS.start_workflow(dbos_worker.dagster_pushdown, request)
                deadline = time.monotonic() + 90
                state = None
                while time.monotonic() < deadline:
                    state = handle.get_status().status
                    if state in {"SUCCESS", "ERROR", "CANCELLED"}:
                        break
                    time.sleep(0.1)
                assert state == "SUCCESS"
            finally:
                DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=2)
            record = instance.get_run_by_id(run.run_id)
            assert record is not None and record.status.value == "SUCCESS"
    finally:
        apply_executor_admission(queue_policy_from_mapping({"queue": "jobs"}))


class _Ingress:
    def __init__(self):
        self.entered = 0
        self.done = False
        self.released = False
        self.lock = threading.Lock()

    def launch(self, request):
        with self.lock:
            self.entered += 1
        return {"run_id": request["submission_key"]}

    def status(self, request):
        return {
            "run_id": request["submission_key"],
            "finished": self.released,
            "status": "SUCCESS" if self.released else "QUEUED",
        }

    def cancel(self, _request):
        return None


def test_project_queues_let_pushdown_progress_while_waits_fill_control(tmp_path, monkeypatch):
    _require_dbos()
    from dagster_workflow_engines import dbos_worker, runtime
    from dbos import DBOS

    def plan(_request):
        ingress.done = True
        return {"status": "SUCCESS", "steps": []}

    monkeypatch.setattr(runtime, "plan_tick", plan)
    assert dbos_worker.dagster_pushdown is not None
    failures = []
    for kind, url in _dbos_urls(tmp_path):
        ingress = _Ingress()
        configure_ingress(ingress)
        compute = f"compute-{uuid4().hex}"
        policy = DBOSQueuePolicy(
            compute_queue=compute,
            control_queue=f"{compute}__control",
            compute_concurrency=2,
            control_concurrency=2,
            max_executor_threads=8,
        )
        DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=0)
        DBOS(
            config={
                "name": f"queues-{kind}-{uuid4().hex}",
                "system_database_url": url,
                "enable_otlp": False,
                "max_executor_threads": policy.max_executor_threads,
            }
        )
        DBOS.launch()
        register_dbos_queues(policy)
        engine = DBOSEngine(url, deployment=str(uuid4()), policy=policy)
        try:
            launch_id = "launch-" + uuid4().hex
            engine.submit(
                launch_id,
                Submission(
                    "dagster.trigger.v1",
                    {"submission_key": "launch-only", "target": "stub", "wait": False},
                    compute,
                ),
            )
            deadline = time.monotonic() + 10
            while engine.status(launch_id) != Status.SUCCEEDED and time.monotonic() < deadline:
                time.sleep(0.02)
            if engine.status(launch_id) != Status.SUCCEEDED:
                failures.append(f"{kind}: launch-only did not finish")
                continue

            parents = []
            for index in range(2):
                workflow_id = f"parent-{index}-" + uuid4().hex
                parents.append(workflow_id)
                engine.submit(
                    workflow_id,
                    Submission(
                        "dagster.trigger.v1",
                        {
                            "submission_key": f"run-{index}",
                            "target": "stub",
                            "wait": True,
                        },
                        compute,
                    ),
                )
            deadline = time.monotonic() + 10
            # launch-only contributed one call; both wait parents must enter
            # before the producer, otherwise control capacity was not saturated.
            while ingress.entered < 3 and time.monotonic() < deadline:
                time.sleep(0.02)
            if ingress.entered != 3:
                failures.append(f"{kind}: both wait parents did not enter")
                continue
            producer = "producer-" + uuid4().hex
            engine.submit(
                producer,
                Submission("dagster.pushdown.v1", {"run_id": "stub"}, compute),
            )
            deadline = time.monotonic() + 15
            while not ingress.done and time.monotonic() < deadline:
                time.sleep(0.02)
            producer_status = engine.status(producer)
            while producer_status != Status.SUCCEEDED and time.monotonic() < deadline:
                time.sleep(0.05)
                producer_status = engine.status(producer)
            if not (ingress.entered == 3 and ingress.done and producer_status == Status.SUCCEEDED):
                failures.append(
                    f"{kind}: entered={ingress.entered} done={ingress.done} "
                    f"producer={producer_status.value}"
                )
                continue
            engine.cancel(parents[0])
            deadline = time.monotonic() + 10
            while engine.status(parents[0]) != Status.CANCELED and time.monotonic() < deadline:
                time.sleep(0.05)
            if engine.status(parents[0]) != Status.CANCELED:
                failures.append(f"{kind}: wait parent was not cancelled")
            # Producer progress is independent of the fake Dagster completion.
            # Release the surviving parent only after cancellation is observed.
            ingress.released = True
            deadline = time.monotonic() + 10
            while engine.status(parents[1]) != Status.SUCCEEDED and time.monotonic() < deadline:
                time.sleep(0.05)
            if engine.status(parents[1]) != Status.SUCCEEDED:
                failures.append(f"{kind}: surviving wait parent did not complete")
            if _threads_in_get_result() != 0:
                failures.append(f"{kind}: executor thread blocked in get_result")
        finally:
            ingress.released = True
            engine.close()
            DBOS.destroy(destroy_registry=False, workflow_completion_timeout_sec=2)
    assert failures == []


def test_cli_worker_runs_pushdown_while_control_waits_are_full(tmp_path, monkeypatch):
    _require_dbos()
    home = tmp_path / "dagster"
    home.mkdir()
    (home / "dagster.yaml").write_text(
        yaml.safe_dump(
            {
                "telemetry": {"enabled": False},
                "run_coordinator": {
                    "module": "dagster._core.run_coordinator",
                    "class": "QueuedRunCoordinator",
                },
            }
        )
    )
    targets = tmp_path / "cli_targets.py"
    targets.write_text(
        textwrap.dedent(
            """
            from dagster_workflow_engines.triggers import Target
            from examples.jobs import static_job

            TARGETS = {"static": Target(static_job, "examples")}
            """
        )
    )
    queue = "cli-" + uuid4().hex
    deployment = "cli-" + uuid4().hex
    database_url = f"sqlite:///{tmp_path}/bindings.db"
    dbos_url = f"sqlite:///{tmp_path}/worker.sqlite"
    env = child_env(
        {
            "DAGSTER_HOME": str(home),
            "WORKFLOW_DATABASE_URL": database_url,
            "WORKFLOW_DEPLOYMENT": deployment,
            "DBOS_DATABASE_URL": dbos_url,
            "DBOS_CONTROL_CONCURRENCY": "2",
            "DBOS_COMPUTE_CONCURRENCY": "2",
            "DBOS_MAX_EXECUTOR_THREADS": "4",
        }
    )
    env["PYTHONPATH"] = str(tmp_path) + os.pathsep + env["PYTHONPATH"]
    monkeypatch.setenv("DAGSTER_HOME", str(home))
    with DagsterInstance.get() as bootstrap:
        assert bootstrap.is_persistent
    log = tmp_path / "worker.log"
    process = open_logged_process(
        [
            sys.executable,
            "-m",
            "dagster_workflow_engines",
            "worker",
            "--backend",
            "dbos",
            "--queue",
            queue,
            "--targets-module",
            "cli_targets",
        ],
        env,
        log,
    )
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError(log.read_text()[-4000:])
            if "DBOS launched" in log.read_text():
                break
            time.sleep(0.05)
        else:
            raise AssertionError(log.read_text()[-4000:])
        config = {
            "backend": "dbos",
            "queue": queue,
            "deployment": deployment,
            "database_url": database_url,
            "dbos_database_url": dbos_url,
            "dbos_control_concurrency": "2",
            "dbos_compute_concurrency": "2",
            "dbos_max_executor_threads": "4",
        }
        coordinator = coordinator_from_config(config)
        try:
            with DagsterInstance.get() as instance:
                ingress = DagsterIngress(
                    instance,
                    coordinator.bindings.database,
                    {"static": Target(static_job, "examples")},
                    deployment=deployment,
                )
                launch = coordinator.submit(
                    "launch-" + uuid4().hex,
                    Submission(
                        "dagster.trigger.v1",
                        {
                            "submission_key": "cli-launch",
                            "target": "static",
                            "wait": False,
                        },
                        queue,
                    ),
                )
                assert result_object(coordinator.wait(launch, timeout=30, interval=0.1))[
                    "run_id"
                ] == (ingress.run_id("cli-launch"))
                waits = []
                for index in range(2):
                    key = f"cli-wait-{index}"
                    waits.append(
                        coordinator.submit(
                            "wait-" + key,
                            Submission(
                                "dagster.trigger.v1",
                                {
                                    "submission_key": key,
                                    "target": "static",
                                    "wait": True,
                                },
                                queue,
                            ),
                        )
                    )
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if all(
                        instance.get_run_by_id(ingress.run_id(f"cli-wait-{index}")) is not None
                        for index in range(2)
                    ):
                        break
                    time.sleep(0.05)
                else:
                    raise AssertionError(log.read_text()[-4000:])
                blocked = coordinator.submit(
                    "blocked-" + uuid4().hex,
                    Submission(
                        "dagster.trigger.v1",
                        {
                            "submission_key": "cli-blocked",
                            "target": "static",
                            "wait": True,
                        },
                        queue,
                    ),
                )
                run = instance.get_run_by_id(ingress.run_id("cli-push"))
                if run is None:
                    from dagster_workflow_engines.runtime import prepare_job

                    run = prepare_job(instance, static_job, run_id=ingress.run_id("cli-push"))
                from dagster_workflow_engines.runtime import run_request

                producer = coordinator.submit(
                    f"dagster:run:{run.run_id}",
                    Submission("dagster.pushdown.v1", run_request(instance, run.run_id), queue),
                )
                assert (
                    result_object(coordinator.wait(producer, timeout=60, interval=0.1))["status"]
                    == "SUCCESS"
                )
                assert instance.get_run_by_id(ingress.run_id("cli-blocked")) is None
                assert coordinator.status(blocked) == Status.PENDING
                coordinator.cancel(waits[0])
                deadline = time.monotonic() + 20
                while (
                    coordinator.status(waits[0]) != Status.CANCELED and time.monotonic() < deadline
                ):
                    time.sleep(0.05)
                assert coordinator.status(waits[0]) == Status.CANCELED
        finally:
            coordinator.close()
    finally:
        kill_group(process)
