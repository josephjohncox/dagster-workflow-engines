"""A long step and a pool wait must heartbeat, or Temporal starts another attempt."""

import asyncio
import os
import shutil
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.runtime import prepare_job, run_request, set_blocking_pool_waiters
from dagster_workflow_engines.temporal_worker import (
    DagsterPushdownWorkflow,
    cancel_activity,
    control_queue_name,
    fail_activity,
    plan_activity,
    step_activity,
)
from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from tests.heartbeat_jobs import heartbeat_pool_job, sleep_job, sleep_pair_job, three_pool_job

pytestmark = [pytest.mark.integration, pytest.mark.temporal]


def _count_starts(instance: DagsterInstance, run_id: str) -> int:
    return sum(
        1
        for entry in instance.all_logs(run_id)
        if entry.dagster_event is not None and entry.dagster_event.is_step_start
    )


def _activity_starts(events) -> Counter[str]:
    scheduled: dict[int, str] = {}
    started: Counter[str] = Counter()
    for event in events:
        if event.HasField("activity_task_scheduled_event_attributes"):
            attributes = event.activity_task_scheduled_event_attributes
            scheduled[event.event_id] = attributes.activity_type.name
        if event.HasField("activity_task_started_event_attributes"):
            scheduled_id = event.activity_task_started_event_attributes.scheduled_event_id
            started[scheduled.get(scheduled_id, "")] += 1
    return started


async def _run_pushdown(instance: DagsterInstance, job, beats: list[int]):
    binary = shutil.which("temporal")
    assert binary is not None
    real = activity.heartbeat

    def counting(*details) -> None:
        real(*details)
        beats.append(1)

    with patch("dagster_workflow_engines.temporal_worker.activity.heartbeat", counting):
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            run = prepare_job(instance, job)
            request = run_request(instance, run.run_id)
            async with (
                Worker(
                    env.client,
                    task_queue="heartbeat",
                    workflows=[DagsterPushdownWorkflow],
                    activities=[step_activity],
                    activity_executor=ThreadPoolExecutor(max_workers=4),
                    max_concurrent_activities=4,
                ),
                Worker(
                    env.client,
                    task_queue=control_queue_name("heartbeat"),
                    activities=[plan_activity, cancel_activity, fail_activity],
                    activity_executor=ThreadPoolExecutor(max_workers=2),
                    max_concurrent_activities=2,
                ),
            ):
                await env.client.execute_workflow(
                    DagsterPushdownWorkflow.run,
                    request,
                    id="heartbeat-" + run.run_id,
                    task_queue="heartbeat",
                )
            handle = env.client.get_workflow_handle("heartbeat-" + run.run_id)
            history = await handle.fetch_history()
            return run.run_id, _activity_starts(history.events)


def test_long_step_heartbeats_and_runs_once(tmp_path, monkeypatch):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    monkeypatch.setenv("HEARTBEAT_SLEEP_SECONDS", "25")
    beats: list[int] = []
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run_id, started = asyncio.run(_run_pushdown(instance, sleep_job, beats))
        assert _count_starts(instance, run_id) == 1
    assert started["dagster.execute_step.v1"] == 1
    assert len(beats) >= 8


def test_pool_wait_heartbeats_and_runs_once(tmp_path):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    beats: list[int] = []
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        storage = instance.event_log_storage
        assert storage.supports_global_concurrency_limits
        storage.set_concurrency_slots("heartbeat-pool", 1)
        assert storage.claim_concurrency_slot(
            "heartbeat-pool", "holder-run", "holder", 0
        ).is_claimed

        def release() -> None:
            time.sleep(22)
            storage.free_concurrency_slot_for_step("holder-run", "holder")

        holder = threading.Thread(target=release)
        holder.start()
        try:
            run_id, started = asyncio.run(_run_pushdown(instance, heartbeat_pool_job, beats))
            assert _count_starts(instance, run_id) == 1
        finally:
            holder.join(timeout=30)
    assert started["dagster.execute_step.v1"] == 1
    assert len(beats) >= 8


def test_saturated_executor_does_not_fail_extra_long_steps(tmp_path, monkeypatch):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    monkeypatch.setenv("HEARTBEAT_SLEEP_SECONDS", "18")
    binary = shutil.which("temporal")
    assert binary is not None

    async def scenario():
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            (tmp_path / "dagster").mkdir()
            with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
                first = prepare_job(instance, sleep_pair_job)
                second = prepare_job(instance, sleep_job)
                async with (
                    Worker(
                        env.client,
                        task_queue="sat",
                        workflows=[DagsterPushdownWorkflow],
                        activities=[step_activity],
                        activity_executor=ThreadPoolExecutor(max_workers=2),
                        max_concurrent_activities=2,
                    ),
                    Worker(
                        env.client,
                        task_queue=control_queue_name("sat"),
                        activities=[plan_activity, cancel_activity, fail_activity],
                        activity_executor=ThreadPoolExecutor(max_workers=2),
                        max_concurrent_activities=2,
                    ),
                ):
                    await asyncio.gather(
                        env.client.execute_workflow(
                            DagsterPushdownWorkflow.run,
                            run_request(instance, first.run_id),
                            id="sat-a",
                            task_queue="sat",
                        ),
                        env.client.execute_workflow(
                            DagsterPushdownWorkflow.run,
                            run_request(instance, second.run_id),
                            id="sat-b",
                            task_queue="sat",
                        ),
                    )
                starts = Counter()
                for workflow_id in ("sat-a", "sat-b"):
                    history = await env.client.get_workflow_handle(workflow_id).fetch_history()
                    starts.update(_activity_starts(history.events))
                assert starts["dagster.execute_step.v1"] == 3
                assert starts["dagster.plan.v1"] >= 2
                assert _count_starts(instance, first.run_id) == 2
                assert _count_starts(instance, second.run_id) == 1

    asyncio.run(scenario())


def test_three_same_pool_steps_finish_when_admission_overflows(tmp_path, monkeypatch):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    monkeypatch.setenv("POOL_HOLD_SECONDS", "6")
    binary = shutil.which("temporal")
    assert binary is not None
    set_blocking_pool_waiters(1)

    async def scenario():
        async with await WorkflowEnvironment.start_local(dev_server_existing_path=binary) as env:
            (tmp_path / "dagster").mkdir()
            with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
                storage = instance.event_log_storage
                storage.set_concurrency_slots("contention-pool", 1)
                run = prepare_job(instance, three_pool_job)
                async with (
                    Worker(
                        env.client,
                        task_queue="pool3",
                        workflows=[DagsterPushdownWorkflow],
                        activities=[step_activity],
                        activity_executor=ThreadPoolExecutor(max_workers=3),
                        max_concurrent_activities=3,
                    ),
                    Worker(
                        env.client,
                        task_queue=control_queue_name("pool3"),
                        activities=[plan_activity, cancel_activity, fail_activity],
                        activity_executor=ThreadPoolExecutor(max_workers=2),
                        max_concurrent_activities=2,
                    ),
                ):
                    result = await env.client.execute_workflow(
                        DagsterPushdownWorkflow.run,
                        run_request(instance, run.run_id),
                        id="pool3",
                        task_queue="pool3",
                    )
                assert result["status"] == "SUCCESS"
                assert _count_starts(instance, run.run_id) == 3
                record = instance.get_run_by_id(run.run_id)
                assert record is not None and record.status.value == "SUCCESS"

    try:
        asyncio.run(scenario())
    finally:
        set_blocking_pool_waiters(27)
