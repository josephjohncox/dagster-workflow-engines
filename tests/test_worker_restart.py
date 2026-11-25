"""Kill and restart real Temporal and DBOS worker processes."""

import json
import os
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Submission
from dagster_workflow_engines.limits import (
    MAX_HISTORY_TICKS,
    ORCHESTRATION_CODE_VERSION,
)
from dagster_workflow_engines.runtime import prepare_job, run_request
from workflow_ipc.database import Database
from workflow_ipc.messages import fingerprint

from examples.jobs import dynamic_job
from tests.crash_targets import partial_job, three_step_job
from tests.crashlib import child_env, kill_group, open_logged_process, wait_ready
from tests.results import result_object

pytestmark = [pytest.mark.integration]


def _load_pg_env() -> None:
    """Fill missing lane URLs from ``RECOVERY_PG_ENV`` when the caller set that path.

    Already-supplied URLs win. There is no machine-specific fallback, and a
    present URL must not be turned into a skip.
    """
    if os.environ.get("POSTGRES_TEST_DATABASE_URL") and os.environ.get("DBOS_TEST_DATABASE_URL"):
        return
    path = os.environ.get("RECOVERY_PG_ENV")
    if not path:
        return
    file = Path(path)
    if not file.is_file():
        pytest.fail("RECOVERY_PG_ENV does not name a readable env file")
    for raw in file.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        key, separator, value = line.partition("=")
        if separator:
            os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def _start_worker(tmp_path: Path, name: str, env: dict):
    barrier = tmp_path / name
    process = open_logged_process(
        [sys.executable, "-m", "tests.restart_worker"],
        child_env({"RESTART_BARRIER_DIR": str(barrier), **env}),
        tmp_path / f"{name}.log",
    )
    try:
        wait_ready(barrier, "worker-ready", timeout=60)
    except Exception:
        kill_group(process)
        raise
    return process


def _success_counts(instance: DagsterInstance, run_id: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for entry in instance.all_logs(run_id):
        event = entry.dagster_event
        if event is not None and event.is_step_success and event.step_key:
            counts[event.step_key] = counts.get(event.step_key, 0) + 1
    return counts


def _submit(config: dict, factory, home: Path):
    home.mkdir(parents=True, exist_ok=True)
    instance = DagsterInstance.local_temp(str(home))
    run = prepare_job(instance, factory)
    request = run_request(instance, run.run_id)
    coordinator = coordinator_from_config(config)
    submission = Submission("dagster.pushdown.v1", request, config["queue"])
    key = f"dagster:run:{run.run_id}"
    execution = coordinator.submit(key, submission)
    return instance, coordinator, execution, request, key, submission


def _exception_text(error: BaseException) -> str:
    parts = []
    seen = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(str(current))
        current = current.__cause__ or current.__context__
    return "\n".join(parts)


def _check_engine(tmp_path: Path, config: dict, *, dbos_log: Path | None = None) -> None:
    queue_env = {
        "RESTART_BACKEND": config["backend"],
        "RESTART_QUEUE": config["queue"],
        "RESTART_ADDRESS": config.get("address", ""),
        "RESTART_DBOS_URL": config.get("dbos_database_url", ""),
        "RESTART_APP_NAME": "restart-" + uuid4().hex,
    }
    worker = _start_worker(tmp_path, "worker-a", queue_env)
    try:
        home = tmp_path / "bad-version"
        home.mkdir()
        instance = DagsterInstance.local_temp(str(home))
        run = prepare_job(instance, three_step_job)
        request = run_request(instance, run.run_id)
        coordinator = coordinator_from_config(config)
        bad = {
            **request,
            "orchestration_code_version": "dagster-workflow-engines.orchestration/0",
        }
        failed = coordinator.submit(
            "bad-version",
            Submission("dagster.pushdown.v1", bad, config["queue"]),
        )
        with pytest.raises(Exception) as caught:
            coordinator.wait(failed, timeout=40, interval=0.1)
        assert "Incompatible orchestration replay" in _exception_text(caught.value)
        coordinator.close()
        instance.dispose()

        intent = tmp_path / "intent.json"
        submitter = open_logged_process(
            [sys.executable, "-m", "tests.crash_child", "submit"],
            child_env(
                {
                    "CRASH_CONFIG": json.dumps(config),
                    "CRASH_HOME": str(tmp_path / "submit-home"),
                    "CRASH_INTENT": str(intent),
                    "CRASH_BARRIER_DIR": str(tmp_path / "submit-barrier"),
                    "CRASH_FAULT": "after_engine_accept_before_local_record",
                    "CRASH_PUBLISHED": str(tmp_path / "unused.json"),
                }
            ),
            tmp_path / "submitter.log",
        )
        try:
            wait_ready(tmp_path / "submit-barrier", "after_engine_accept_before_local_record")
            info = json.loads(intent.read_text())
            bindings = Database(config["database_url"])
            with bindings.transaction() as tx:
                row = tx.execute(
                    "SELECT execution_id, submitted FROM workflow_bindings WHERE submission_key=?",
                    (info["key"],),
                ).fetchone()
            assert row is not None and row[1] == 0
            accepted = row[0]
            kill_group(submitter)
        finally:
            if submitter.poll() is None:
                kill_group(submitter)
        recovered = coordinator_from_config(config)
        try:
            execution = recovered.submit(info["key"], Submission(**info["submission"]))
            assert execution.execution_id == accepted
            assert recovered.bindings.submitted(execution)
            assert (
                result_object(recovered.wait(execution, timeout=60, interval=0.1))["status"]
                == "SUCCESS"
            )
        finally:
            recovered.close()

        instance, coordinator, execution, _request, _key, _submission = _submit(
            config, three_step_job, tmp_path / "chain"
        )
        try:
            assert _waited(coordinator, execution)["status"] == "SUCCESS"
            if config["backend"] == "dbos":
                from dagster_workflow_engines.dbos import DBOSEngine

                assert isinstance(coordinator.engine, DBOSEngine)
                child = "cont-" + fingerprint(
                    [
                        execution.execution_id,
                        ORCHESTRATION_CODE_VERSION,
                        MAX_HISTORY_TICKS,
                    ]
                )
                handle = coordinator.engine.client.retrieve_workflow(child)
                assert handle.get_status().status == "SUCCESS"
            counts = _success_counts(instance, _request["run_id"])
            assert counts == {"first": 1, "second": 1, "third": 1}
        finally:
            coordinator.close()
            instance.dispose()
    finally:
        kill_group(worker)

    fault_env = {**queue_env, "RESTART_FAULT": "after_event_log_before_activity_ack"}
    worker = _start_worker(tmp_path, "worker-b", fault_env)
    instance, coordinator, execution, request, _key, _submission = _submit(
        config, dynamic_job, tmp_path / "dynamic"
    )
    try:
        wait_ready(tmp_path / "worker-b", "after_event_log_before_activity_ack", timeout=60)
        kill_group(worker)
        assert _success_counts(instance, request["run_id"]).get("emit") == 1
        worker = _start_worker(tmp_path, "worker-c", queue_env)
        assert _waited(coordinator, execution)["status"] == "SUCCESS"
        assert _success_counts(instance, request["run_id"]) == {
            "emit": 1,
            "double[a]": 1,
            "double[b]": 1,
            "total": 1,
        }
    finally:
        coordinator.close()
        instance.dispose()
        if worker.poll() is None:
            kill_group(worker)

    partial_root = tmp_path / "partial"
    partial_root.mkdir()
    partial_env = {
        **queue_env,
        "CRASH_EFFECT_PATH": str(partial_root / "effect"),
        "CRASH_PARTIAL_PATH": str(partial_root / "partial"),
        "CRASH_SINK_PATH": str(partial_root / "sink"),
        "CRASH_PARTIAL_BARRIER": "partial-output",
        "CRASH_BARRIER_DIR": str(partial_root / "barrier"),
    }
    worker = _start_worker(tmp_path, "worker-d", partial_env)
    instance, coordinator, execution, request, _key, _submission = _submit(
        config, partial_job, tmp_path / "partial-home"
    )
    try:
        wait_ready(partial_root / "barrier", "partial-output", timeout=60)
        assert int((partial_root / "effect").read_text()) == 1
        assert not (partial_root / "sink").exists()
        assert "partial_source" not in _success_counts(instance, request["run_id"])
        kill_group(worker)
        clean = {key: value for key, value in partial_env.items() if key != "CRASH_PARTIAL_BARRIER"}
        worker = _start_worker(tmp_path, "worker-e", clean)
        assert _waited(coordinator, execution)["status"] == "SUCCESS"
        assert int((partial_root / "effect").read_text()) == 2
        assert int((partial_root / "sink").read_text()) == 1
        assert _success_counts(instance, request["run_id"]) == {
            "partial_source": 1,
            "partial_sink": 1,
        }
    finally:
        coordinator.close()
        instance.dispose()
        if worker.poll() is None:
            kill_group(worker)

    if dbos_log is not None and config["backend"] == "dbos":
        blocked = {**queue_env, "RESTART_FAULT": "after_event_log_before_activity_ack"}
        worker = _start_worker(tmp_path, "worker-f", blocked)
        instance, coordinator, execution, _request, _key, _submission = _submit(
            config, three_step_job, tmp_path / "version-home"
        )
        try:
            wait_ready(tmp_path / "worker-f", "after_event_log_before_activity_ack")
            kill_group(worker)
            alien = {
                **queue_env,
                # DBOS version names are unique across applications in one database.
                "RESTART_APP_VERSION": "incompatible-" + queue_env["RESTART_APP_NAME"],
            }
            worker = _start_worker(tmp_path, "worker-alien", alien)
            log = (tmp_path / "worker-alien.log").read_text(errors="replace")
            assert "No workflows to recover" in log
            assert coordinator.engine.status(execution.execution_id).value != "succeeded"
            kill_group(worker)
            worker = _start_worker(tmp_path, "worker-g", queue_env)
            assert _waited(coordinator, execution)["status"] == "SUCCESS"
        finally:
            coordinator.close()
            instance.dispose()
            if worker.poll() is None:
                kill_group(worker)


@pytest.mark.temporal
def test_temporal_worker_restart(tmp_path):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1")
    import asyncio
    import shutil

    from temporalio.testing import WorkflowEnvironment

    binary = shutil.which("temporal")
    assert binary is not None

    async def scenario():
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            address = env.client.service_client.config.target_host
            config = {
                "backend": "temporal",
                "database_url": f"sqlite:///{tmp_path}/bindings.db",
                "address": address,
                "namespace": "default",
                "queue": "restart",
            }
            await asyncio.to_thread(_check_engine, tmp_path, config)

    asyncio.run(scenario())


@pytest.mark.dbos
def test_dbos_sqlite_worker_restart(tmp_path):
    if not os.getenv("RUN_DBOS_LOCAL") and not os.getenv("DBOS_TEST_DATABASE_URL"):
        pytest.skip("Set RUN_DBOS_LOCAL=1 or DBOS_TEST_DATABASE_URL")
    if os.getenv("DBOS_TEST_DATABASE_URL"):
        pytest.skip("SQLite worker restart is separate from the PostgreSQL lane")
    config = {
        "backend": "dbos",
        "database_url": f"sqlite:///{tmp_path}/bindings.db",
        "dbos_database_url": f"sqlite:///{tmp_path}/dbos.sqlite",
        "deployment": uuid4().hex,
        "queue": "restart",
    }
    _check_engine(tmp_path, config, dbos_log=tmp_path / "worker-alien.log")


@pytest.mark.dbos
@pytest.mark.postgres
def test_dbos_postgres_worker_restart(tmp_path):
    _load_pg_env()
    url = os.environ.get("DBOS_TEST_DATABASE_URL")
    if not url:
        pytest.fail("DBOS_TEST_DATABASE_URL missing from the private lane")
    config = {
        "backend": "dbos",
        "database_url": f"sqlite:///{tmp_path}/bindings.db",
        "dbos_database_url": url,
        "deployment": uuid4().hex,
        "queue": "restart-" + uuid4().hex[:8],
    }
    _check_engine(tmp_path, config, dbos_log=tmp_path / "worker-alien.log")


def _waited(coordinator, execution) -> dict[str, object]:
    return result_object(coordinator.wait(execution, timeout=60, interval=0.1))
