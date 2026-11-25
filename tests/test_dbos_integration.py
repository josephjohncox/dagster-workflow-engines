import os
from uuid import uuid4

import pytest
from dagster import DagsterInstance
from dagster._core.launcher.base import LaunchRunContext
from dagster_workflow_engines import dbos_worker  # noqa: F401 - register workflows before launch
from dagster_workflow_engines.core import Bindings, Coordinator, Submission
from dagster_workflow_engines.dbos import DBOSEngine
from dagster_workflow_engines.runtime import prepare_job, run_request
from dbos import DBOS
from workflow_ipc.database import Database

from examples.jobs import dynamic_job, static_job
from tests.handoff import check_step_handoff
from tests.results import result_object

pytestmark = [pytest.mark.integration, pytest.mark.dbos]


@pytest.mark.parametrize("factory", [static_job, dynamic_job])
def test_dbos_pushdown_and_reattach(tmp_path, factory):
    if not os.getenv("RUN_DBOS_LOCAL") and not os.getenv("DBOS_TEST_DATABASE_URL"):
        pytest.skip("Set RUN_DBOS_LOCAL=1 (SQLite) or DBOS_TEST_DATABASE_URL (PostgreSQL)")
    url = os.getenv("DBOS_TEST_DATABASE_URL", f"sqlite:///{tmp_path}/dbos.sqlite")
    DBOS(
        config={
            "name": f"dagster-test-{uuid4().hex}",
            "system_database_url": url,
            "enable_otlp": False,
        }
    )
    DBOS.launch()
    queue = f"test-dagster-{uuid4().hex}"
    DBOS.register_queue(queue, global_concurrency=4)
    engine = DBOSEngine(url, deployment=str(uuid4()))
    try:
        coordinator = Coordinator(engine, Bindings(Database(f"sqlite:///{tmp_path}/bindings.db")))
        (tmp_path / "dagster").mkdir(exist_ok=True)
        overrides = {
            "run_launcher": {
                "module": "dagster_workflow_engines.adapters",
                "class": "DurableRunLauncher",
                "config": {
                    "backend": "dbos",
                    "database_url": coordinator.bindings.database.url,
                    "dbos_database_url": url,
                    "deployment": engine.identity.removeprefix("dbos:"),
                    "queue": queue,
                },
            }
        }
        with DagsterInstance.local_temp(str(tmp_path / "dagster"), overrides=overrides) as instance:
            run = prepare_job(instance, factory)
            submission = Submission("dagster.pushdown.v1", run_request(instance, run.run_id), queue)
            key = f"dagster:run:{run.run_id}"
            instance.run_launcher.launch_run(LaunchRunContext(run, None))
            execution = coordinator.submit(key, submission)
        reopened = Coordinator(engine, Bindings(Database(coordinator.bindings.database.url)))
        assert reopened.submit(key, submission) == execution
        assert (
            result_object(reopened.wait(execution, timeout=60, interval=0.1))["status"] == "SUCCESS"
        )
        assert reopened.reconcile() == {}
        if factory is static_job:
            check_step_handoff(tmp_path, overrides["run_launcher"]["config"])
    finally:
        engine.close()
        DBOS.destroy(workflow_completion_timeout_sec=5)
