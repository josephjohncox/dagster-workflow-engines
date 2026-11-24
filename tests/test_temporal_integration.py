import asyncio
import os
import shutil
from concurrent.futures import ThreadPoolExecutor

import pytest
from dagster import DagsterInstance
from dagster._core.launcher.base import LaunchRunContext
from dagster_workflow_engines.core import Bindings, Coordinator, Submission
from dagster_workflow_engines.runtime import prepare_job, run_request
from dagster_workflow_engines.temporal import TemporalEngine
from dagster_workflow_engines.temporal_worker import (
    DagsterPushdownWorkflow,
    DagsterStepWorkflow,
    cancel_activity,
    control_queue_name,
    fail_activity,
    plan_activity,
    step_activity,
)
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from workflow_ipc.database import Database

from examples.jobs import dynamic_job, static_job
from tests.handoff import check_step_handoff

pytestmark = [pytest.mark.integration, pytest.mark.temporal]


@pytest.mark.parametrize("factory", [static_job, dynamic_job])
def test_temporal_pushdown_and_reattach(tmp_path, factory):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    binary = shutil.which("temporal")
    assert binary is not None

    async def scenario():
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            with (
                ThreadPoolExecutor(max_workers=16) as pool,
                ThreadPoolExecutor(max_workers=4) as control,
            ):
                async with (
                    Worker(
                        env.client,
                        task_queue="test",
                        workflows=[DagsterPushdownWorkflow, DagsterStepWorkflow],
                        activities=[step_activity],
                        activity_executor=pool,
                        max_concurrent_activities=16,
                    ),
                    Worker(
                        env.client,
                        task_queue=control_queue_name("test"),
                        activities=[plan_activity, cancel_activity, fail_activity],
                        activity_executor=control,
                        max_concurrent_activities=4,
                    ),
                ):
                    engine = await asyncio.to_thread(
                        TemporalEngine, env.client.service_client.config.target_host
                    )
                    try:
                        bindings = Bindings(Database(f"sqlite:///{tmp_path}/bindings.db"))
                        coordinator = Coordinator(engine, bindings)
                        (tmp_path / "dagster").mkdir(exist_ok=True)
                        overrides = {
                            "run_launcher": {
                                "module": "dagster_workflow_engines.adapters",
                                "class": "DurableRunLauncher",
                                "config": {
                                    "backend": "temporal",
                                    "database_url": bindings.database.url,
                                    "address": env.client.service_client.config.target_host,
                                    "queue": "test",
                                },
                            }
                        }
                        with DagsterInstance.local_temp(
                            str(tmp_path / "dagster"), overrides=overrides
                        ) as instance:
                            run = prepare_job(instance, factory)
                            request = run_request(instance, run.run_id)
                            submission = Submission("dagster.pushdown.v1", request, "test")
                            key = f"dagster:run:{run.run_id}"
                            await asyncio.to_thread(
                                instance.run_launcher.launch_run, LaunchRunContext(run, None)
                            )
                            execution = await asyncio.to_thread(coordinator.submit, key, submission)
                            # The parent continues independently after this client/instance scope.
                        reopened = Coordinator(engine, Bindings(Database(bindings.database.url)))
                        assert (
                            await asyncio.to_thread(reopened.submit, key, submission) == execution
                        )
                        result = await asyncio.wait_for(
                            env.client.get_workflow_handle(execution.execution_id).result(), 90
                        )
                        assert result["status"] == "SUCCESS"
                        assert len(await asyncio.to_thread(reopened.reconcile)) == 1
                        if factory is static_job:
                            await asyncio.to_thread(
                                check_step_handoff, tmp_path, overrides["run_launcher"]["config"]
                            )
                    finally:
                        engine.close()

    asyncio.run(scenario())
