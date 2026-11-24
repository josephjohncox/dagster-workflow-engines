"""Shared behavioral checks, run against real engine workers rather than fakes."""

from dataclasses import asdict
from threading import Event

import pytest
from dagster import DagsterEvent
from dagster_workflow_engines.core import Status, Submission
from datafusion import SessionContext
from datafusion.substrait import Serde
from datafusion_workflows.runner import Query
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore


def check_native_contracts(coordinator, ingress, queue, tmp_path):
    ready = Event()
    original_launch = ingress.launch

    def notify(request):
        result = original_launch(request)
        ready.set()
        return result

    ingress.launch = notify

    def submit(key, request):
        return coordinator.submit(key, Submission("dagster.trigger.v1", request, queue))

    request = {"target": "static", "submission_key": "launch-only", "wait": False}
    launched = coordinator.wait(submit("parent-launch", request), timeout=30, interval=0.1)
    assert launched["run_id"] == ingress.run_id("launch-only")
    assert ingress.status(request)["status"] == "QUEUED"

    ready.clear()
    waiting = submit("parent-wait", {**request, "wait": True})
    assert ready.wait(30)
    ingress.instance.report_dagster_event(
        DagsterEvent(event_type_value="PIPELINE_SUCCESS", job_name="static_job"),
        launched["run_id"],
    )
    assert coordinator.wait(waiting, timeout=30, interval=0.1)["status"] == "SUCCESS"

    for propagate in [False, True]:
        ready.clear()
        child = {
            "target": "static",
            "submission_key": f"cancel-{propagate}",
            "wait": True,
            "cancel_on_parent": propagate,
        }
        parent = submit(f"parent-cancel-{propagate}", child)
        assert ready.wait(30)
        coordinator.cancel(parent)
        with pytest.raises(Exception) as caught:
            coordinator.wait(parent, timeout=30, interval=0.1)
        assert not isinstance(caught.value, TimeoutError)
        assert coordinator.status(parent) == Status.CANCELED
        # DBOS cancellation is cooperative; an external reconciler implements
        # the opt-in parent -> Dagster policy even after a parent has stopped.
        ingress.reconcile_cancellations(coordinator.engine.status)
        assert ingress.status(child)["status"] == ("CANCELED" if propagate else "QUEUED")

    sql = "select cast(42 as bigint) as answer"
    queries = [Query.sql(sql), Query.substrait(Serde.serialize_bytes(sql, SessionContext()))]
    for index, query in enumerate(queries):
        execution = coordinator.submit(
            f"stage-{index}",
            Submission(
                "datafusion.stage.v1",
                {"submission_key": f"query-{index}", "query": asdict(query)},
                queue,
            ),
        )
        result = ArtifactRef.from_dict(coordinator.wait(execution, timeout=30, interval=0.1))
        assert LocalArtifactStore(tmp_path / "reader").read_table(result).to_pydict() == {
            "answer": [42]
        }
