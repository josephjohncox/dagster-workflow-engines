"""Apply terminal engine state to Dagster once, without stopping the other bindings."""

import json
import logging

from dagster_workflow_engines.core import Coordinator, Execution, Status
from dagster_workflow_engines.identity import engine_identity, execution_id, submission_key
from dagster_workflow_engines.runtime import _event, open_run

logger = logging.getLogger(__name__)

_DAGSTER_TERMINAL = {
    Status.SUCCEEDED: "SUCCESS",
    Status.FAILED: "FAILURE",
    Status.CANCELED: "CANCELED",
}


class ReconciliationError(RuntimeError):
    """One or more bindings failed after every other binding was attempted."""

    def __init__(self, failures: list[dict[str, str]]):
        self.failures = failures
        super().__init__(f"{len(failures)} binding(s) were not applied to Dagster")


def reconcile_runs(coordinator: Coordinator) -> dict:
    """Project terminal pushdown state into Dagster.

    A binding already marked applied is not opened again. A failure on one
    binding does not skip the remaining rows. Dagster being down leaves the
    applied bit unset so the next pass retries only that binding.
    """
    outcomes = coordinator.reconcile()
    with coordinator.bindings.database.transaction() as tx:
        rows = tx.execute(
            """SELECT submission_key, execution_id, request, dagster_applied
            FROM workflow_bindings WHERE engine=? ORDER BY submission_key""",
            (coordinator.engine.identity,),
        ).fetchall()
    failures: list[dict[str, str]] = []
    for key, stored_id, body, applied in rows:
        if applied:
            continue
        if not str(key).startswith("dagster:run:"):
            continue
        try:
            _apply_binding(coordinator, key, stored_id, body)
        except Exception as exc:
            logger.error("Binding %s was not applied (%s)", key, type(exc).__name__)
            failures.append(
                {"key": str(key), "execution_id": str(stored_id), "error": type(exc).__name__}
            )
    if failures:
        raise ReconciliationError(failures)
    return outcomes


def _apply_binding(coordinator: Coordinator, key: str, stored_execution_id: str, body: str) -> None:
    try:
        request = json.loads(body)
    except ValueError as exc:
        raise RuntimeError("Corrupt persisted run binding") from exc
    if not isinstance(request, dict) or request.get("workflow") != "dagster.pushdown.v1":
        return
    # The row is already this binding's record. Do not reserve its decoded JSON
    # again: an older release may have stored it under a digest that a fresh
    # encoding of the same data would not reproduce.
    execution = Execution(
        engine_identity(coordinator.engine.identity),
        submission_key(key),
        execution_id(stored_execution_id),
    )
    status = coordinator.status(execution)
    expected = _DAGSTER_TERMINAL.get(status)
    if expected is None:
        return
    with open_run(request["payload"]) as (instance, run):
        if status == Status.SUCCEEDED and run.status.value != "SUCCESS":
            _event(instance, run, "PIPELINE_SUCCESS", message="Reconciled durable completion")
        elif status == Status.FAILED and run.status.value != "FAILURE":
            instance.report_run_failed(run, "Reconciled durable workflow failure")
        elif status == Status.CANCELED and run.status.value != "CANCELED":
            instance.report_run_canceled(run, "Reconciled durable workflow cancellation")
        current = instance.get_run_by_id(run.run_id)
        if current is None or current.status.value != expected:
            raise RuntimeError("Dagster did not record the reconciled terminal state")
    coordinator.bindings.mark_dagster_applied(execution)


def iter_bindings(coordinator: Coordinator) -> list[Execution]:
    with coordinator.bindings.database.transaction() as tx:
        rows = tx.execute(
            """SELECT submission_key, execution_id FROM workflow_bindings
            WHERE engine=? ORDER BY submission_key""",
            (coordinator.engine.identity,),
        ).fetchall()
    identity = engine_identity(coordinator.engine.identity)
    return [Execution(identity, submission_key(key), execution_id(eid)) for key, eid in rows]
