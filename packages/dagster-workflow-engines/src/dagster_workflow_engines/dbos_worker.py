"""DBOS-owned orchestration with one durable child per delegated step.

Waiting for a child used to call ``WorkflowHandle.get_result`` on the worker
thread. Each history continuation kept that thread until the descendant
finished, so a bounded executor stalled once the chain was deeper than the
pool, and an unbounded pool grew a thread per generation. Child workflows are
therefore async: ``await handle.get_result()`` parks the workflow on the event
loop and returns the executor thread. ``MAX_HISTORY_TICKS`` still caps the
steps recorded in one execution.

This source no longer replays a workflow that is mid-wait inside the previous
synchronous ``get_result`` chain. DBOS identifies that binary by hashing this
file, so those rows stay on the old application version until a process with
that source finishes them. ``ORCHESTRATION_CODE_VERSION`` is unchanged: a
recorded mismatch still fails before further graph commands run.
"""

import asyncio

from dbos import DBOS, SetWorkflowID
from workflow_ipc.messages import fingerprint

from dagster_workflow_engines import runtime
from dagster_workflow_engines.limits import (
    MAX_HISTORY_TICKS,
    MAX_POOL_WAIT_SECONDS,
    ORCHESTRATION_CODE_VERSION,
    UnsupportedExecution,
    require_code_version,
)
from dagster_workflow_engines.runtime import PoolBusy


@DBOS.step(name="dagster.plan.v1")
async def plan_step(request: dict) -> dict:
    return await asyncio.to_thread(runtime.plan_tick, request)


@DBOS.step(name="dagster.execute_step.v1")
async def execute_step(request: dict) -> dict:
    return await asyncio.to_thread(runtime.execute_step, request)


@DBOS.workflow(name="dagster.step.v1")
async def dagster_step(request: dict) -> dict:
    delay = 0.5
    waited = 0.0
    while True:
        try:
            return await execute_step(request)
        except PoolBusy:
            if waited >= MAX_POOL_WAIT_SECONDS:
                raise
            await DBOS.sleep_async(delay)
            waited += delay
            delay = min(delay * 2, 5.0)


@DBOS.step(name="dagster.fail.v1")
async def fail_step(request: dict) -> None:
    await asyncio.to_thread(runtime.fail_run, request)


@DBOS.workflow(name="dagster.pushdown.v1")
async def dagster_pushdown(request: dict) -> dict:
    try:
        require_code_version(request.get("orchestration_code_version"))
        return await _pushdown(request)
    except UnsupportedExecution:
        raise
    except Exception:
        await fail_step(request)
        raise


async def _pushdown(request: dict) -> dict:
    # Each generation records a bounded number of frontiers, then delegates the
    # same execution's remainder to a deterministic child. The caller's workflow
    # id does not change; the parent returns the child's result.
    for _ in range(MAX_HISTORY_TICKS):
        frontier = await plan_step(request)
        if frontier["status"] == "SUCCESS":
            return frontier
        if frontier["status"] != "STARTED":
            raise RuntimeError(f"Dagster run ended: {frontier['status']}")
        handles = []
        for step in frontier["steps"]:
            child_id = "step-" + fingerprint([DBOS.workflow_id, step["key"], step["attempt"]])
            with SetWorkflowID(child_id):
                handles.append(await DBOS.start_workflow_async(dagster_step, step))
        for handle in handles:
            await handle.get_result()
        if not frontier["steps"]:
            await DBOS.sleep_async(1)
    continued = {**request, "orchestration_code_version": ORCHESTRATION_CODE_VERSION}
    continuation_id = "cont-" + fingerprint(
        [DBOS.workflow_id, ORCHESTRATION_CODE_VERSION, MAX_HISTORY_TICKS]
    )
    with SetWorkflowID(continuation_id):
        continuation = await DBOS.start_workflow_async(dagster_pushdown, continued)
    return await continuation.get_result()
