"""Real sandbox and frozen-history coverage for legacy step submissions."""

import asyncio
import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from uuid import uuid4

import pytest
from dagster import DagsterInstance
from dagster._grpc.types import ExecuteStepArgs
from dagster._serdes import serialize_value
from dagster_workflow_engines.runtime import prepare_job
from dagster_workflow_engines.temporal_worker import DagsterStepWorkflow, step_activity
from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from examples.jobs import static_job
from tests.legacy_step_workflow import BaselineStepWorkflow

pytestmark = [pytest.mark.integration, pytest.mark.temporal]


@activity.defn(name="dagster.execute_step.v1")
async def complete_baseline_step(_request: dict) -> dict:
    return {"key": "seed"}


def _binary() -> str:
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1")
    binary = shutil.which("temporal")
    assert binary is not None
    return binary


def _payload(instance: DagsterInstance) -> tuple[str, dict]:
    run = prepare_job(instance, static_job)
    assert run.job_code_origin is not None
    args = ExecuteStepArgs(
        job_origin=run.job_code_origin,
        run_id=run.run_id,
        step_keys_to_execute=["seed"],
        instance_ref=instance.get_ref(),
    )
    return run.run_id, {"args": serialize_value(args)}


def test_args_only_envelope_executes_in_real_sandbox(tmp_path):
    binary = _binary()
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run_id, payload = _payload(instance)

        async def scenario():
            async with await WorkflowEnvironment.start_local(
                dev_server_existing_path=binary
            ) as env:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    async with Worker(
                        env.client,
                        task_queue="legacy-input",
                        workflows=[DagsterStepWorkflow],
                        activities=[step_activity],
                        activity_executor=pool,
                        max_concurrent_activities=2,
                    ):
                        result = await env.client.execute_workflow(
                            "dagster.step.v1",
                            payload,
                            id=str(uuid4()),
                            task_queue="legacy-input",
                            execution_timeout=timedelta(seconds=30),
                        )
                        assert result == {"key": "seed"}

        asyncio.run(scenario())
        assert (
            sum(
                entry.dagster_event is not None and entry.dagster_event.is_step_success
                for entry in instance.all_logs(run_id)
            )
            == 1
        )


def test_baseline_step_history_replays_with_current_workflow(tmp_path):
    binary = _binary()
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        _, payload = _payload(instance)

        async def scenario():
            async with await WorkflowEnvironment.start_local(
                dev_server_existing_path=binary
            ) as env:
                async with Worker(
                    env.client,
                    task_queue="baseline-history",
                    workflows=[BaselineStepWorkflow],
                    activities=[complete_baseline_step],
                ):
                    workflow_id = str(uuid4())
                    assert await env.client.execute_workflow(
                        "dagster.step.v1",
                        payload,
                        id=workflow_id,
                        task_queue="baseline-history",
                        execution_timeout=timedelta(seconds=30),
                    ) == {"key": "seed"}
                history = await env.client.get_workflow_handle(workflow_id).fetch_history()
                await Replayer(workflows=[DagsterStepWorkflow]).replay_workflow(history)

        asyncio.run(scenario())
