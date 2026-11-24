"""DBOS triggers; run the cancellation reconciler for opt-in propagation.

Durable wait polls Dagster, then parks with ``DBOS.sleep_async``. That wait
must not occupy an executor thread. It does still occupy its DBOS queue slot
until the workflow finishes, so the worker registers this workflow on the
control queue rather than on the compute queue used by pushdown.
"""

import asyncio

from dbos import DBOS

from dagster_workflow_engines.limits import require_code_version

_ingress = None


def configure_ingress(ingress) -> None:
    global _ingress
    _ingress = ingress


def ingress():
    if _ingress is None:
        raise RuntimeError(
            "Configure the worker's allowlisted Dagster ingress before DBOS.launch()"
        )
    return _ingress


@DBOS.step(name="dagster.trigger.launch.v1")
async def launch_step(request: dict) -> dict:
    return await asyncio.to_thread(ingress().launch, request)


@DBOS.step(name="dagster.trigger.status.v1")
async def status_step(request: dict) -> dict:
    return await asyncio.to_thread(ingress().status, request)


@DBOS.workflow(name="dagster.trigger.v1")
async def dagster_trigger(request: dict) -> dict:
    require_code_version(request.get("orchestration_code_version"))
    request = {**request, "parent_id": DBOS.workflow_id}
    launched = await launch_step(request)
    if not request.get("wait", False):
        return launched
    while True:
        state = await status_step(request)
        if state["finished"]:
            if state["status"] != "SUCCESS":
                raise RuntimeError(f"Dagster run {state['run_id']}: {state['status']}")
            return state
        await DBOS.sleep_async(1)
