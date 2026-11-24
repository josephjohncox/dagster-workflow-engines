import asyncio
import os
import shutil
from uuid import uuid4

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.core import Bindings, Coordinator
from dagster_workflow_engines.triggers import DagsterIngress, Target
from workflow_ipc.database import Database

from examples.jobs import static_job
from tests.controller_crash import check_controller_crash
from tests.native_contracts import check_native_contracts

pytestmark = [pytest.mark.integration]


@pytest.mark.parametrize(
    "backend",
    [
        pytest.param("temporal", marks=pytest.mark.temporal),
        pytest.param("dbos", marks=pytest.mark.dbos),
    ],
)
def test_real_reverse_triggers_cancellation_and_datafusion(tmp_path, monkeypatch, backend):
    if backend == "temporal" and not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1")
    if (
        backend == "dbos"
        and not os.getenv("RUN_DBOS_LOCAL")
        and not os.getenv("DBOS_TEST_DATABASE_URL")
    ):
        pytest.skip("Set RUN_DBOS_LOCAL=1 or DBOS_TEST_DATABASE_URL")
    monkeypatch.setenv("DATAFUSION_DATABASE_URL", f"sqlite:///{tmp_path}/datafusion.db")
    monkeypatch.setenv("DATAFUSION_ARTIFACT_ROOT", str(tmp_path / "artifacts"))
    db = Database(f"sqlite:///{tmp_path}/bindings.db")
    queue = f"contracts-{uuid4().hex}"
    home = tmp_path / "dagster"
    home.mkdir()
    with DagsterInstance.local_temp(
        str(home),
        overrides={
            "run_coordinator": {
                "module": "dagster._core.run_coordinator",
                "class": "QueuedRunCoordinator",
            }
        },
    ) as instance:
        ingress = DagsterIngress(
            instance, db, {"static": Target(static_job, "examples")}, deployment=str(uuid4())
        )
        if backend == "dbos":
            import datafusion_workflows.dbos  # noqa: F401 - register optional stage workflow
            from dagster_workflow_engines import dbos_worker  # noqa: F401 - register pushdown
            from dagster_workflow_engines.dbos import DBOSEngine
            from dagster_workflow_engines.dbos_triggers import configure_ingress
            from dbos import DBOS

            configure_ingress(ingress)
            url = os.getenv("DBOS_TEST_DATABASE_URL", f"sqlite:///{tmp_path}/dbos.sqlite")
            DBOS(
                config={
                    "name": f"contracts-{uuid4().hex}",
                    "system_database_url": url,
                    "enable_otlp": False,
                }
            )
            DBOS.launch()
            DBOS.register_queue(queue, global_concurrency=8)
            engine = DBOSEngine(url, deployment=str(uuid4()))
            try:
                coordinator = Coordinator(engine, Bindings(db))
                check_native_contracts(coordinator, ingress, queue, tmp_path)
                check_controller_crash(
                    coordinator,
                    {
                        "backend": "dbos",
                        "database_url": db.url,
                        "dbos_database_url": url,
                        "deployment": engine.identity.removeprefix("dbos:"),
                        "queue": queue,
                    },
                    tmp_path,
                )
            finally:
                engine.close()
                DBOS.destroy(workflow_completion_timeout_sec=5)
        else:
            from dagster_workflow_engines.temporal import TemporalEngine
            from dagster_workflow_engines.temporal_worker import serve
            from temporalio.testing import WorkflowEnvironment

            async def scenario():
                binary = shutil.which("temporal")
                assert binary is not None
                async with await WorkflowEnvironment.start_local(
                    dev_server_existing_path=binary
                ) as env:
                    task = asyncio.create_task(
                        serve(env.client, queue, ingress=ingress, datafusion=True)
                    )
                    engine = await asyncio.to_thread(
                        TemporalEngine, env.client.service_client.config.target_host
                    )
                    try:
                        await asyncio.wait_for(
                            asyncio.to_thread(
                                check_native_contracts,
                                Coordinator(engine, Bindings(db)),
                                ingress,
                                queue,
                                tmp_path,
                            ),
                            120,
                        )
                        await asyncio.to_thread(
                            check_controller_crash,
                            Coordinator(engine, Bindings(db)),
                            {
                                "backend": "temporal",
                                "database_url": db.url,
                                "queue": queue,
                                "address": env.client.service_client.config.target_host,
                            },
                            tmp_path,
                        )
                    finally:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        engine.close()

            asyncio.run(scenario())
