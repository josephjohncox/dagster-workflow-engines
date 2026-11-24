"""Temporal launch-only / durable-wait Dagster triggers."""

import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from dagster_workflow_engines.limits import UnsupportedExecution, require_code_version
    from dagster_workflow_engines.temporal_worker import _control_activity_kwargs


class TriggerActivities:
    def __init__(self, ingress):
        self.ingress = ingress

    @activity.defn(name="dagster.trigger.launch.v1")
    def launch(self, request: dict) -> dict:
        return self.ingress.launch(request)

    @activity.defn(name="dagster.trigger.status.v1")
    def status(self, request: dict) -> dict:
        return self.ingress.status(request)

    @activity.defn(name="dagster.trigger.cancel.v1")
    def cancel(self, request: dict) -> None:
        self.ingress.cancel(request)


@workflow.defn(name="dagster.trigger.v1")
class DagsterTriggerWorkflow:
    @workflow.run
    async def run(self, request: dict) -> dict:
        try:
            require_code_version(request.get("orchestration_code_version"))
        except UnsupportedExecution as error:
            raise ApplicationError(str(error), non_retryable=True) from error
        request = {**request, "parent_id": workflow.info().workflow_id}
        try:
            launched = await workflow.execute_activity(
                "dagster.trigger.launch.v1",
                request,
                **_control_activity_kwargs(),
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(
                    maximum_attempts=3,
                    non_retryable_error_types=[
                        "ValueError",
                        "KeyError",
                        "ConflictError",
                        "DagsterInvalidConfigError",
                    ],
                ),
            )
            if not request.get("wait", False):
                return launched
            for _ in range(500):
                state = await workflow.execute_activity(
                    "dagster.trigger.status.v1",
                    request,
                    **_control_activity_kwargs(),
                    start_to_close_timeout=timedelta(minutes=1),
                )
                if state["finished"]:
                    if state["status"] != "SUCCESS":
                        raise ApplicationError(
                            f"Dagster run {state['run_id']}: {state['status']}", non_retryable=True
                        )
                    return state
                await workflow.sleep(1)
            workflow.continue_as_new(request)
        except asyncio.CancelledError:
            if request.get("cancel_on_parent", False):
                await asyncio.shield(
                    workflow.execute_activity(
                        "dagster.trigger.cancel.v1",
                        request,
                        **_control_activity_kwargs(),
                        start_to_close_timeout=timedelta(minutes=1),
                    )
                )
            raise
