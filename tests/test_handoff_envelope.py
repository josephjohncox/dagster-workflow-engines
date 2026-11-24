"""The real Dagster handoff envelope must be consumable by the step workflow."""

import asyncio
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock, patch

import pytest
from dagster import DagsterInstance
from dagster._core.executor.step_delegating.step_handler.base import StepHandlerContext
from dagster._grpc.types import ExecuteStepArgs
from dagster._serdes import serialize_value
from dagster_workflow_engines.adapters import DurableStepHandler
from dagster_workflow_engines.core import Bindings, Coordinator, Submission
from dagster_workflow_engines.runtime import prepare_job
from dagster_workflow_engines.temporal_worker import DagsterStepWorkflow, workflow
from temporalio.exceptions import ApplicationError
from workflow_ipc.database import Database

from examples.jobs import static_job
from tests.test_core import MemoryEngine


@pytest.mark.parametrize("legacy", [False, True])
def test_handoff_envelope_reaches_activity_without_workflow_task_failure(tmp_path, legacy):
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, static_job)
        assert run.job_code_origin is not None
        args = ExecuteStepArgs(
            job_origin=run.job_code_origin,
            run_id=run.run_id,
            step_keys_to_execute=["seed"],
            instance_ref=instance.get_ref(),
        )
        if legacy:
            payload = {"args": serialize_value(args)}
        else:
            handler = DurableStepHandler(Mock(), "test")
            context = cast(StepHandlerContext, SimpleNamespace(execute_step_args=args))
            _, submission = handler._request(context)
            payload = submission.payload
        calls = []

        async def complete(name, received, **kwargs):
            assert name == "dagster.execute_step.v1"
            assert received["args"] == payload["args"]
            calls.append(kwargs)
            return {"key": "seed"}

        with (
            patch.object(workflow, "execute_activity", new=complete),
            patch.object(workflow, "patched", return_value=True),
        ):
            result = asyncio.run(DagsterStepWorkflow().run(payload))
        assert result == {"key": "seed"}
        assert len(calls) == 1
        assert calls[0]["activity_id"] == "seed:0"


def test_reserved_legacy_handoff_identity_is_reused(tmp_path):
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, static_job)
        assert run.job_code_origin is not None
        args = ExecuteStepArgs(
            job_origin=run.job_code_origin,
            run_id=run.run_id,
            step_keys_to_execute=["seed"],
            instance_ref=instance.get_ref(),
        )
        engine = MemoryEngine()
        coordinator = Coordinator(engine, Bindings(Database(f"sqlite:///{tmp_path}/bindings.db")))
        handler = DurableStepHandler(coordinator, "test")
        context = cast(
            StepHandlerContext,
            SimpleNamespace(
                execute_step_args=args,
                instance=instance,
                dagster_run=run,
            ),
        )
        key, _ = handler._request(context)
        legacy = Submission("dagster.step.v1", {"args": serialize_value(args)}, "test")
        reserved = coordinator.submit(key, legacy)
        list(handler.launch_step(context))
        assert coordinator.submit(key, legacy) == reserved
        assert len(engine.executions) == 1


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"args": "bad", "key": "seed", "attempt": "not-an-int"},
        {"args": "bad", "key": "seed", "attempt": None},
        {"args": "bad", "key": None, "attempt": 0},
        {"args": "bad", "key": "", "attempt": 0},
        {"args": "bad", "key": "seed", "attempt": -1},
        {"args": "bad", "key": "seed", "attempt": True},
    ],
)
def test_invalid_handoff_fails_once(payload):
    with pytest.raises(ApplicationError, match="Step handoff") as raised:
        asyncio.run(DagsterStepWorkflow().run(payload))
    assert raised.value.non_retryable is True
