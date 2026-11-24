"""Synchronous client facade over one owned Temporal asyncio event loop."""

import asyncio
from concurrent.futures import Future
from contextlib import suppress
from threading import Thread
from typing import Any

from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowHistoryEventFilterType,
)
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from dagster_workflow_engines.core import Status, Submission
from dagster_workflow_engines.temporal_security import (
    TemporalSecurity,
    redact_connection_error,
    temporal_connect_kwargs,
)


class TemporalEngine:
    def __init__(
        self,
        address: str = "localhost:7233",
        namespace: str = "default",
        *,
        security: TemporalSecurity | None = None,
    ):
        self.identity = f"temporal:{address}/{namespace}"
        self._security = security
        self.loop = asyncio.new_event_loop()
        self.thread = Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self._current_run: dict[str, str] = {}
        try:
            self.client = self._run(self._connect(address, namespace))
        except BaseException:
            self.close()
            raise

    async def _connect(self, address: str, namespace: str):
        kwargs = temporal_connect_kwargs(address, self._security)
        try:
            return await Client.connect(address, namespace=namespace, **kwargs)
        except Exception as exc:
            sanitized = redact_connection_error(exc, self._security)
            if sanitized is not exc:
                raise sanitized from None
            raise

    def _run(self, coroutine):
        future: Future = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        return future.result()

    def submit(self, execution_id: str, submission: Submission) -> None:
        async def start():
            # Reject duplicate completed IDs as well as attaching to active IDs.
            with suppress(WorkflowAlreadyStartedError):
                await self.client.start_workflow(
                    submission.workflow,
                    submission.payload,
                    id=execution_id,
                    task_queue=submission.queue,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                )

        self._run(start())

    def status(self, execution_id: str) -> Status:
        state = self._run(self._describe_latest(execution_id))
        return {
            WorkflowExecutionStatus.RUNNING: Status.RUNNING,
            WorkflowExecutionStatus.COMPLETED: Status.SUCCEEDED,
            WorkflowExecutionStatus.CANCELED: Status.CANCELED,
            WorkflowExecutionStatus.TERMINATED: Status.CANCELED,
            WorkflowExecutionStatus.FAILED: Status.FAILED,
            WorkflowExecutionStatus.CONTINUED_AS_NEW: Status.RUNNING,
            WorkflowExecutionStatus.TIMED_OUT: Status.FAILED,
        }.get(state, Status.UNKNOWN)

    async def _describe_latest(self, execution_id: str):
        """Status of the run continue-as-new has reached.

        ``describe`` returns the current run without waiting. A close-event
        history read is used only after that call already reports
        continue-as-new, because filtering for a close event can block until
        the run actually closes. The next run id is what
        ``result(follow_runs=True)`` follows.
        """
        run_id = self._current_run.get(execution_id)
        handle = self.client.get_workflow_handle(execution_id, run_id=run_id)
        described = await handle.describe()
        if described.run_id:
            self._current_run[execution_id] = described.run_id
        if described.status != WorkflowExecutionStatus.CONTINUED_AS_NEW:
            return described.status
        events = handle.fetch_history_events(
            event_filter_type=WorkflowHistoryEventFilterType.CLOSE_EVENT,
            wait_new_event=False,
        )
        async for event in events:
            kind, nxt = self._close_status(event)
            if nxt and nxt != described.run_id:
                self._current_run[execution_id] = nxt
                return await self._describe_latest(execution_id)
            return kind
        return described.status

    @staticmethod
    def _close_status(event) -> tuple[WorkflowExecutionStatus, str]:
        if event.HasField("workflow_execution_completed_event_attributes"):
            attributes = event.workflow_execution_completed_event_attributes
            return WorkflowExecutionStatus.COMPLETED, attributes.new_execution_run_id
        if event.HasField("workflow_execution_continued_as_new_event_attributes"):
            attributes = event.workflow_execution_continued_as_new_event_attributes
            return WorkflowExecutionStatus.CONTINUED_AS_NEW, attributes.new_execution_run_id
        if event.HasField("workflow_execution_failed_event_attributes"):
            attributes = event.workflow_execution_failed_event_attributes
            return WorkflowExecutionStatus.FAILED, attributes.new_execution_run_id
        if event.HasField("workflow_execution_canceled_event_attributes"):
            return WorkflowExecutionStatus.CANCELED, ""
        if event.HasField("workflow_execution_terminated_event_attributes"):
            return WorkflowExecutionStatus.TERMINATED, ""
        if event.HasField("workflow_execution_timed_out_event_attributes"):
            return WorkflowExecutionStatus.TIMED_OUT, ""
        return WorkflowExecutionStatus.RUNNING, ""

    def result(self, execution_id: str) -> Any:
        async def result():
            return await self.client.get_workflow_handle(execution_id).result()

        return self._run(result())

    def cancel(self, execution_id: str) -> None:
        async def cancel():
            await self.client.get_workflow_handle(execution_id).cancel()

        self._run(cancel())

    def close(self) -> None:
        if self.loop.is_closed():
            return

        async def shutdown():
            current = asyncio.current_task()
            tasks = [task for task in asyncio.all_tasks() if task is not current]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        self._run(shutdown())
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join()
        self.loop.close()
