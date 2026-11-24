"""Dagster work performed only in activities/steps, never in replayed workflows.

Workers and Dagster must share instance storage, code, and a durable IO manager.
The event log is the source for dynamic graph expansion and terminal step state.
"""

import hashlib
import json
import subprocess
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager

from dagster import DagsterEvent, DagsterInstance
from dagster._core.definitions.reconstruct import reconstructable
from dagster._core.execution.api import create_execution_plan
from dagster._core.execution.plan.active import ActiveExecution
from dagster._core.execution.retries import RetryMode
from dagster._core.instance.ref import InstanceRef
from dagster._core.storage.dagster_run import DagsterRunStatus
from dagster._grpc.types import ExecuteStepArgs
from dagster._serdes import deserialize_value, serialize_value
from dagster._utils.hosted_user_process import recon_job_from_origin
from workflow_ipc.faults import fault_point

from dagster_workflow_engines.limits import (
    MAX_FRONTIER_REPLY_BYTES,
    MAX_FRONTIER_STEPS,
    MAX_STEP_PAYLOAD_BYTES,
    UnsupportedExecution,
    assert_pools_enforceable,
    assert_supported_code,
    pools_for_plan,
    step_concurrency_pool,
)


@contextmanager
def open_run(request: dict):
    reference = deserialize_value(request["instance_ref"], InstanceRef)
    with DagsterInstance.from_ref(reference) as instance:
        run = instance.get_run_by_id(request["run_id"])
        if run is None or run.job_code_origin is None:
            raise ValueError("A persisted Dagster run with a Python code origin is required")
        yield instance, run


def run_request(instance: DagsterInstance, run_id: str) -> dict:
    # Fails for ephemeral instances instead of claiming cross-process durability.
    return {"instance_ref": serialize_value(instance.get_ref()), "run_id": run_id}


def _event(instance, run, kind, **kwargs):
    event = DagsterEvent(event_type_value=kind, job_name=run.job_name, **kwargs)
    instance.report_dagster_event(event, run.run_id)
    return event


def plan_tick(request: dict) -> dict:
    """Reconstruct static/dynamic ready work from committed Dagster events.

    The durable parent workflow records each returned frontier before scheduling
    its members. No graph state lives exclusively in the Dagster daemon.
    Frontiers and step payloads are bounded so one tick cannot exceed the
    engine's command limits; leftover ready steps are returned on the next tick.
    """
    with open_run(request) as (instance, run):
        if run.is_finished:
            return {"status": run.status.value, "steps": []}
        if run.status == DagsterRunStatus.CANCELING:
            instance.report_run_canceled(run)
            return {"status": "CANCELED", "steps": []}
        assert_supported_code(run)
        origin = run.job_code_origin
        assert origin is not None
        recon = recon_job_from_origin(origin).get_subset(
            op_selection=run.resolved_op_selection,
            asset_selection=run.asset_selection,
            asset_check_selection=run.asset_check_selection,
        )
        plan = create_execution_plan(
            recon, run_config=run.run_config, instance_ref=instance.get_ref()
        )
        # Resolved step handles, including aliases, nested graphs, and legacy tags.
        # Reject before any Dagster event is written.
        assert_pools_enforceable(instance, pools_for_plan(plan))
        if run.status != DagsterRunStatus.STARTED:
            _event(instance, run, "PIPELINE_START")
        active = ActiveExecution(plan, RetryMode.ENABLED)
        active.__enter__()
        # Deliberately reconstruct a possibly incomplete state. ActiveExecution's
        # normal __exit__ checks for full completion, so do not call it on a tick.
        ready = {s.key: s for s in active.get_steps_to_execute()}
        failures = []
        retry_deadlines = {}
        entries = instance.all_logs(run.run_id)
        last_starts = {
            entry.dagster_event.step_key: index
            for index, entry in enumerate(entries)
            if entry.dagster_event is not None and entry.dagster_event.is_step_start
        }
        for index, entry in enumerate(entries):
            event = entry.dagster_event
            if event is None or not event.is_step_event:
                continue
            if event.is_step_skipped:
                # Skips are re-derived below from upstream outputs.
                continue
            # Ignore partial outputs from an interrupted invocation superseded
            # by a later STEP_START; retain retry records to reconstruct attempts.
            if index < last_starts.get(event.step_key, -1) and not event.is_step_up_for_retry:
                continue
            if event.is_step_failure:
                failures.append(event.step_key)
            if event.is_step_up_for_retry:
                retry_deadlines[event.step_key] = entry.timestamp + (
                    event.step_retry_data.seconds_to_wait or 0
                )
                event = event._replace(
                    event_specific_data=event.step_retry_data._replace(seconds_to_wait=None)
                )
            if (
                event.is_successful_output
                or event.is_step_success
                or event.is_step_failure
                or event.is_step_up_for_retry
            ):
                active.handle_event(event)
                if event.step_key is not None and not event.is_successful_output:
                    ready.pop(event.step_key, None)
            for step in active.get_steps_to_execute():
                ready[step.key] = step
            # Drain optional-output skips and failed-dependency abandonment.
            for step in active.get_steps_to_skip():
                active.mark_skipped(step.key)
            for step in active.get_steps_to_abandon():
                active.mark_abandoned(step.key)

        # Drain no-event cases (empty dynamic expansion and optional outputs).
        while True:
            skipped = list(active.get_steps_to_skip())
            abandoned = list(active.get_steps_to_abandon())
            for step in skipped:
                active.mark_skipped(step.key)
            for step in abandoned:
                active.mark_abandoned(step.key)
            for step in active.get_steps_to_execute():
                ready[step.key] = step
            if not skipped and not abandoned:
                break

        if active.is_complete:
            if failures:
                instance.report_run_failed(run, f"Delegated steps failed: {failures}")
                return {"status": "FAILURE", "steps": []}
            _event(instance, run, "PIPELINE_SUCCESS")
            return {"status": "SUCCESS", "steps": []}
        state = active.get_known_state()
        steps = []
        for key in sorted(ready):
            if retry_deadlines.get(key, 0) > time.time():
                continue
            args = ExecuteStepArgs(
                job_origin=origin,
                run_id=run.run_id,
                step_keys_to_execute=[key],
                instance_ref=instance.get_ref(),
                retry_mode=RetryMode.DEFERRED,
                known_state=state,
                should_verify_step=False,
            )
            encoded = serialize_value(args)
            step_bytes = len(encoded.encode())
            if step_bytes > MAX_STEP_PAYLOAD_BYTES:
                raise UnsupportedExecution(
                    f"Step {key} payload is {step_bytes} bytes; limit is {MAX_STEP_PAYLOAD_BYTES}"
                )
            candidate = [
                *steps,
                {
                    "key": key,
                    "attempt": state.get_retry_state().get_attempt_count(key),
                    "args": encoded,
                },
            ]
            reply = {"status": "STARTED", "steps": candidate}
            reply_bytes = len(json.dumps(reply, separators=(",", ":")).encode())
            if reply_bytes > MAX_FRONTIER_REPLY_BYTES:
                if steps:
                    break
                raise UnsupportedExecution(
                    f"Frontier reply is {reply_bytes} bytes; limit is {MAX_FRONTIER_REPLY_BYTES}"
                )
            steps.append(candidate[-1])
            if len(steps) >= MAX_FRONTIER_STEPS:
                break
        return {"status": "STARTED", "steps": steps}


def _pool_for(instance: DagsterInstance, args: ExecuteStepArgs, key: str) -> str | None:
    """Pool for the resolved step, taken from the persisted run origin.

    The plan is rebuilt once per run and step. A pool retry must not reconstruct
    the job on every admission attempt.
    """
    scope = hashlib.sha256(serialize_value(instance.get_ref()).encode()).hexdigest()
    cache_key = (scope, args.run_id, key)
    with _pool_cache_guard:
        if cache_key in _resolved_pools:
            _resolved_pools.move_to_end(cache_key)
            return _resolved_pools[cache_key]
    run = instance.get_run_by_id(args.run_id)
    if run is None:
        raise ValueError("Step arguments reference a missing Dagster run")
    assert_supported_code(run)
    if args.job_origin is None:
        raise ValueError("Step arguments require a job code origin")
    assert run.job_code_origin is not None
    recon = recon_job_from_origin(run.job_code_origin).get_subset(
        op_selection=run.resolved_op_selection,
        asset_selection=run.asset_selection,
        asset_check_selection=run.asset_check_selection,
    )
    plan = create_execution_plan(
        recon,
        run_config=run.run_config,
        known_state=args.known_state,
        instance_ref=instance.get_ref(),
    )
    pools = pools_for_plan(plan)
    assert_pools_enforceable(instance, pools)
    try:
        step = plan.get_step_by_key(key)
    except Exception as exc:
        raise ValueError(f"Step {key} is not in the execution plan") from exc
    pool = step_concurrency_pool(step)
    return _remember_pool(cache_key, pool)


def _remember_pool(cache_key: tuple[str, str, str], pool: str | None) -> str | None:
    with _pool_cache_guard:
        _resolved_pools[cache_key] = pool
        _resolved_pools.move_to_end(cache_key)
        while len(_resolved_pools) > POOL_CACHE_MAXSIZE:
            _resolved_pools.popitem(last=False)
    return pool


class PoolBusy(RuntimeError):
    """The pool slot is held and every in-process waiter permit is taken."""


# In-process waiters stay one below the compute-pool size so a recovered holder
# can still obtain a thread. ``serve`` sets this to its compute slot count minus one.
_waiter_limit = 27
_waiters = 0
_waiter_guard = threading.Lock()
POOL_CACHE_MAXSIZE = 512
_pool_cache_guard = threading.Lock()
_resolved_pools: OrderedDict[tuple[str, str, str], str | None] = OrderedDict()


def set_blocking_pool_waiters(limit: int) -> None:
    """How many step calls may sleep inside admission.

    Zero means every contested claim returns ``PoolBusy`` immediately. That is
    the budget for a one-thread executor: the thread must stay free to run the
    holder and to retry admission from workflow time.
    """
    global _waiter_limit
    if limit < 0:
        raise ValueError("Pool admission waiter budget cannot be negative")
    with _waiter_guard:
        _waiter_limit = limit


def blocking_pool_waiters() -> int:
    with _waiter_guard:
        return _waiter_limit


def _acquire_waiter() -> bool:
    global _waiters
    with _waiter_guard:
        if _waiters >= _waiter_limit:
            return False
        _waiters += 1
        return True


def _release_waiter() -> None:
    global _waiters
    with _waiter_guard:
        _waiters -= 1


def _claim_pool(instance: DagsterInstance, pool: str, run_id: str, key: str) -> None:
    storage = instance.event_log_storage
    status = storage.claim_concurrency_slot(pool, run_id, key, 0)
    if status.is_claimed:
        return
    if not _acquire_waiter():
        raise PoolBusy(f"Concurrency pool {pool} is held")
    try:
        while True:
            status = storage.claim_concurrency_slot(pool, run_id, key, 0)
            if status.is_claimed:
                return
            time.sleep(0.05)
    finally:
        _release_waiter()


def execute_step(request: dict) -> dict:
    """Run one Dagster step in its own process; outputs go through Dagster's IO manager."""
    args = deserialize_value(request["args"], ExecuteStepArgs)
    if args.instance_ref is None or not args.step_keys_to_execute:
        raise ValueError("Step arguments must carry a persistent instance and step selection")
    key = args.step_keys_to_execute[0]
    with DagsterInstance.from_ref(args.instance_ref) as instance:
        pool = _pool_for(instance, args, key)
        # Lost activity completion after STEP_SUCCESS must not reexecute the op.
        events = [entry.dagster_event for entry in instance.all_logs(args.run_id)]
        before = len(events)
        if any(e is not None and e.step_key == key and e.is_step_success for e in events):
            if pool:
                instance.event_log_storage.free_concurrency_slot_for_step(args.run_id, key)
            fault_point("after_event_log_before_activity_ack")
            return {"key": key}
        if pool:
            _claim_pool(instance, pool, args.run_id, key)
        root = instance.root_directory
    step_error: BaseException | None = None
    try:
        fault_point("before_step_subprocess")
        # The child owns the execution lock and dies if this process does.
        # No shell. The only command is Dagster's registered step API.
        from dagster_workflow_engines.step_process import run_owned_step

        run_owned_step(root, args.run_id, key, request["args"])
    except subprocess.CalledProcessError as exc:
        # Helper death can leave the compute process running. run_owned_step
        # waits for that process to drop the fence before returning, so the
        # slot below is still held until the op has stopped.
        step_error = exc
    finally:
        if pool:
            with DagsterInstance.from_ref(args.instance_ref) as instance:
                instance.event_log_storage.free_concurrency_slot_for_step(args.run_id, key)
    with DagsterInstance.from_ref(args.instance_ref) as instance:
        events = [entry.dagster_event for entry in instance.all_logs(args.run_id)][before:]
        finished = any(
            e is not None
            and e.step_key == key
            and (e.is_step_success or e.is_step_failure or e.is_step_up_for_retry)
            for e in events
        )
        if not finished:
            if step_error is not None:
                raise step_error
            raise RuntimeError(f"Step {key} exited without a terminal or retry event")
    fault_point("after_event_log_before_activity_ack")
    return {"key": key}


def fail_run(request: dict) -> None:
    with open_run(request) as (instance, run):
        if not run.is_finished:
            instance.report_run_failed(run, "Durable orchestration or step infrastructure failed")


def cancel_run(request: dict) -> None:
    with open_run(request) as (instance, run):
        if not run.is_finished:
            instance.report_run_canceled(run, "Durable parent workflow canceled")


def prepare_job(instance: DagsterInstance, factory, *, run_id: str | None = None, config=None):
    """Convenience for local submissions with a reconstructable module-level factory."""
    recon = reconstructable(factory)
    return instance.create_run_for_job(
        recon.get_definition(),
        run_id=run_id,
        run_config=config,
        job_code_origin=recon.get_python_origin(),
    )
