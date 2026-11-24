"""Temporal-owned orchestration. Only activities touch Dagster or the filesystem."""

import asyncio
import contextvars
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from dagster_workflow_engines import runtime
    from dagster_workflow_engines.limits import (
        MAX_HISTORY_TICKS,
        MAX_POOL_WAIT_SECONDS,
        ORCHESTRATION_CODE_VERSION,
        UnsupportedExecution,
        require_code_version,
    )


def _versioned_request(request: dict) -> dict:
    try:
        require_code_version(request.get("orchestration_code_version"))
    except UnsupportedExecution as error:
        raise ApplicationError(str(error), non_retryable=True) from error
    return request


def control_queue_name(queue: str) -> str:
    """Plan, cancel, fail, and trigger activities stay off the step executor."""
    return f"{queue}__control"


def _control_task_queue() -> str:
    return control_queue_name(workflow.info().task_queue)


def _control_activity_kwargs() -> dict:
    """New runs use the control queue. Replays of older commands stay on the workflow queue."""
    if workflow.patched("control-queue-v1"):
        return {"task_queue": _control_task_queue()}
    return {}


def _step_retry_policy() -> RetryPolicy:
    return RetryPolicy(
        maximum_attempts=3,
        non_retryable_error_types=["UnsupportedExecution", "ValueError", "PoolBusy"],
    )


def _pool_busy(error: BaseException) -> bool:
    current: BaseException | None = error
    while current is not None:
        if isinstance(current, ApplicationError) and current.type == "PoolBusy":
            return True
        current = current.__cause__
    return False


def _step_identity(step: dict) -> tuple[str, int]:
    """Activity id for a frontier step or an already-submitted args-only handoff.

    ``DurableStepHandler`` used to record only ``{"args": ...}``. Reading
    ``key`` unconditionally failed the workflow task and Temporal retried that
    task forever. Missing or unreadable input fails the workflow once.
    """
    if "key" in step and "attempt" in step:
        key, supplied_attempt = step["key"], step["attempt"]
        if (
            not isinstance(key, str)
            or not key
            or isinstance(supplied_attempt, bool)
            or not isinstance(supplied_attempt, (int, str))
        ):
            raise ApplicationError("Step handoff identity is invalid", non_retryable=True)
        try:
            attempt = int(supplied_attempt)
        except (ValueError, TypeError) as error:
            raise ApplicationError("Step handoff attempt is invalid", non_retryable=True) from error
        if attempt < 0:
            raise ApplicationError("Step handoff attempt cannot be negative", non_retryable=True)
        return key, attempt
    encoded = step.get("args")
    if not isinstance(encoded, str) or not encoded:
        raise ApplicationError(
            "Step handoff requires serialized args or an explicit key and attempt",
            non_retryable=True,
        )
    with workflow.unsafe.imports_passed_through():
        from dagster._grpc.types import ExecuteStepArgs
        from dagster._serdes import deserialize_value

    try:
        decoded = deserialize_value(encoded, ExecuteStepArgs)
    except Exception as exc:
        raise ApplicationError("Step handoff args are not readable", non_retryable=True) from exc
    keys = tuple(decoded.step_keys_to_execute or ())
    if len(keys) != 1 or not keys[0]:
        raise ApplicationError("A handoff must select exactly one step", non_retryable=True)
    key = keys[0]
    attempt = 0
    if decoded.known_state is not None:
        attempt = int(decoded.known_state.get_retry_state().get_attempt_count(key))
    return key, attempt


async def _execute_pooled_step(step: dict) -> dict:
    """Retry admission overflow in workflow time. Real step failures keep three attempts."""
    key, attempt = _step_identity(step)
    delay = 0.5
    waited = 0.0
    while True:
        try:
            return await workflow.execute_activity(
                "dagster.execute_step.v1",
                step,
                activity_id=f"{key}:{attempt}",
                start_to_close_timeout=timedelta(hours=24),
                heartbeat_timeout=timedelta(seconds=15),
                retry_policy=_step_retry_policy(),
            )
        except ActivityError as error:
            if not _pool_busy(error) or waited >= MAX_POOL_WAIT_SECONDS:
                raise
            await workflow.sleep(delay)
            waited += delay
            delay = min(delay * 2, 5.0)


def _activity_policy() -> RetryPolicy:
    return RetryPolicy(
        maximum_attempts=3,
        non_retryable_error_types=["UnsupportedExecution", "ValueError"],
    )


async def _schedule_frontier(request: dict) -> dict:
    frontier = await workflow.execute_activity(
        "dagster.plan.v1",
        request,
        start_to_close_timeout=timedelta(minutes=5),
        retry_policy=_activity_policy(),
        **_control_activity_kwargs(),
    )
    if frontier["status"] == "SUCCESS":
        return frontier
    if frontier["status"] != "STARTED":
        raise ApplicationError(f"Dagster run ended: {frontier['status']}", non_retryable=True)
    await asyncio.gather(*[_execute_pooled_step(step) for step in frontier["steps"]])
    if not frontier["steps"]:
        await workflow.sleep(1)
    return frontier


@activity.defn(name="dagster.plan.v1")
def plan_activity(request: dict) -> dict:
    return runtime.plan_tick(request)


@activity.defn(name="dagster.execute_step.v1")
def step_activity(request: dict) -> dict:
    """Heartbeat from a thread that still carries the activity context.

    ``activity.heartbeat`` reads a ``ContextVar``. A plain ``Thread`` starts
    empty, so the beat must run inside ``contextvars.copy_context()``. A
    swallowed heartbeat error would leave the 15s timeout armed while this
    attempt kept running.
    """
    stop = threading.Event()
    failure: list[BaseException] = []
    context = contextvars.copy_context()

    def beat() -> None:
        try:
            while not stop.wait(2):
                activity.heartbeat()
        except BaseException as exc:
            if not stop.is_set():
                failure.append(exc)

    thread = threading.Thread(target=lambda: context.run(beat), name="step-heartbeat", daemon=True)
    thread.start()
    try:
        result = runtime.execute_step(request)
    except runtime.PoolBusy as exc:
        raise ApplicationError(str(exc), type="PoolBusy", non_retryable=True) from exc
    finally:
        stop.set()
        thread.join(timeout=5)
    if failure:
        raise RuntimeError("Step activity heartbeat failed") from failure[0]
    return result


@activity.defn(name="dagster.cancel.v1")
def cancel_activity(request: dict) -> None:
    runtime.cancel_run(request)


@activity.defn(name="dagster.fail.v1")
def fail_activity(request: dict) -> None:
    runtime.fail_run(request)


@workflow.defn(name="dagster.step.v1")
class DagsterStepWorkflow:
    @workflow.run
    async def run(self, request: dict) -> dict:
        _step_identity(request)
        if workflow.patched("step-activity-policy-v1"):
            return await _execute_pooled_step(request)
        # Baseline histories used auto activity id "1" and no heartbeat
        # timeout. Preserve those commands when replaying an in-flight run.
        return await workflow.execute_activity(
            "dagster.execute_step.v1",
            request,
            start_to_close_timeout=timedelta(hours=24),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )


@workflow.defn(name="dagster.pushdown.v1")
class DagsterPushdownWorkflow:
    @workflow.run
    async def run(self, request: dict) -> dict:
        try:
            # Histories started before the version marker keep the original commands.
            if workflow.patched("orchestration-code-v1"):
                return await self._run_versioned(request)
            return await self._run_legacy(request)
        except asyncio.CancelledError:
            await asyncio.shield(
                workflow.execute_activity(
                    "dagster.cancel.v1",
                    request,
                    start_to_close_timeout=timedelta(minutes=1),
                    **_control_activity_kwargs(),
                )
            )
            raise
        except Exception:
            await workflow.execute_activity(
                "dagster.fail.v1",
                request,
                start_to_close_timeout=timedelta(minutes=1),
                **_control_activity_kwargs(),
            )
            raise

    async def _run_legacy(self, request: dict) -> dict:
        for _ in range(100):
            frontier = await workflow.execute_activity(
                "dagster.plan.v1",
                request,
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=RetryPolicy(maximum_attempts=3),
                **_control_activity_kwargs(),
            )
            if frontier["status"] == "SUCCESS":
                return frontier
            if frontier["status"] != "STARTED":
                raise ApplicationError(
                    f"Dagster run ended: {frontier['status']}", non_retryable=True
                )
            await asyncio.gather(*[_execute_pooled_step(step) for step in frontier["steps"]])
            if not frontier["steps"]:
                await workflow.sleep(1)
        workflow.continue_as_new(request)
        raise AssertionError("continue_as_new returns")

    async def _run_versioned(self, request: dict) -> dict:
        _versioned_request(request)
        for _ in range(MAX_HISTORY_TICKS):
            frontier = await _schedule_frontier(request)
            if frontier["status"] == "SUCCESS":
                return frontier
        continued = {**request, "orchestration_code_version": ORCHESTRATION_CODE_VERSION}
        workflow.continue_as_new(continued)
        raise AssertionError("continue_as_new returns")


async def serve(client, queue: str = "dagster", *, ingress=None, datafusion: bool = False) -> None:
    workflows = [DagsterPushdownWorkflow, DagsterStepWorkflow]
    control_activities = [plan_activity, cancel_activity, fail_activity]
    step_activities = [step_activity]
    if ingress is not None:
        from dagster_workflow_engines.temporal_triggers import (
            DagsterTriggerWorkflow,
            TriggerActivities,
        )

        trigger_activities = TriggerActivities(ingress)
        workflows.append(DagsterTriggerWorkflow)
        control_activities.extend(
            [trigger_activities.launch, trigger_activities.status, trigger_activities.cancel]
        )
    if datafusion:
        from datafusion_workflows.temporal import DataFusionStageWorkflow, execute_stage

        workflows.append(DataFusionStageWorkflow)
        step_activities.append(execute_stage)
    # Step admission cannot exceed the threads that can heartbeat. Plan, cancel,
    # fail, and triggers use a separate executor. The compute worker still
    # registers those activities so a replay that scheduled them on the workflow
    # queue can finish. One thread stays out of pool admission for a recovered holder.
    compute_slots = 28
    control_slots = 4
    runtime.set_blocking_pool_waiters(compute_slots - 1)
    with (
        ThreadPoolExecutor(max_workers=compute_slots) as compute_pool,
        ThreadPoolExecutor(max_workers=control_slots) as control_pool,
    ):
        compute = Worker(
            client,
            task_queue=queue,
            workflows=workflows,
            activities=[*step_activities, *control_activities],
            activity_executor=compute_pool,
            max_concurrent_activities=compute_slots,
        )
        control = Worker(
            client,
            task_queue=control_queue_name(queue),
            activities=control_activities,
            activity_executor=control_pool,
            max_concurrent_activities=control_slots,
        )
        await asyncio.gather(compute.run(), control.run())
