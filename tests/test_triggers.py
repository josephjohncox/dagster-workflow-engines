from concurrent.futures import ThreadPoolExecutor

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.core import Status
from dagster_workflow_engines.triggers import DagsterIngress, Target
from workflow_ipc.database import Database
from workflow_ipc.messages import ConflictError

from examples.jobs import static_job


def test_native_run_id_deduplication_and_optional_cancellation(tmp_path):
    with DagsterInstance.local_temp(
        str(tmp_path),
        overrides={
            "run_coordinator": {
                "module": "dagster._core.run_coordinator",
                "class": "QueuedRunCoordinator",
            },
        },
    ) as instance:
        ingress = DagsterIngress(
            instance,
            Database(f"sqlite:///{tmp_path}/ingress.db"),
            {"static": Target(static_job, "examples")},
            deployment="test",
        )
        request = {
            "submission_key": "caller",
            "target": "static",
            "parent_id": "parent",
            "cancel_on_parent": True,
        }
        with ThreadPoolExecutor(max_workers=4) as pool:
            runs = list(pool.map(lambda _: ingress.launch(request), range(8)))
        assert len({run["run_id"] for run in runs}) == 1
        assert len(instance.get_runs()) == 1
        assert ingress.status(request)["status"] == "QUEUED"
        with pytest.raises(ConflictError):
            ingress.launch({**request, "config": {"different": True}})
        ingress.launch(
            {
                "submission_key": "detached",
                "target": "static",
                "parent_id": "other",
                "cancel_on_parent": False,
            }
        )
        assert ingress.reconcile_cancellations(lambda _: Status.CANCELED) == 1
        assert ingress.status(request)["status"] == "CANCELED"
        assert ingress.status({"submission_key": "detached"})["status"] == "QUEUED"
