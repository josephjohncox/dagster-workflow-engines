"""Idempotent durable-engine -> Dagster submission for shared-storage deployments."""

from dataclasses import dataclass
from typing import Any, cast
from uuid import NAMESPACE_URL, uuid5

from dagster import DagsterInstance
from dagster._core.definitions.reconstruct import reconstructable
from dagster._core.errors import DagsterRunAlreadyExists
from dagster._core.remote_origin import (
    RegisteredCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.run_coordinator.queued_run_coordinator import QueuedRunCoordinator
from dagster._core.storage.dagster_run import DagsterRunStatus
from dagster._core.workspace.context import BaseWorkspaceRequestContext
from workflow_ipc.database import Database
from workflow_ipc.messages import ConflictError, fingerprint
from workflow_ipc.migrations import Migration, Schema, migrate

from dagster_workflow_engines.core import Status


def _create_trigger_requests(tx) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS dagster_trigger_requests (
        deployment TEXT NOT NULL, submission_key TEXT NOT NULL, digest TEXT NOT NULL,
        run_id TEXT NOT NULL, parent_id TEXT, cancel_on_parent INTEGER NOT NULL,
        PRIMARY KEY (deployment, submission_key)
    )""")


TRIGGER_SCHEMA = Schema(
    "dagster_workflow_engines.triggers",
    (Migration(1, _create_trigger_requests),),
)


@dataclass(frozen=True)
class Target:
    factory: Any
    location: str
    repository: str = "__repository__"


class DagsterIngress:
    """Trusted workers share Dagster storage; callers select allowlisted targets.

    The deterministic run ID is enforced by Dagster run storage, rather than a
    racy GraphQL lookup-before-launch. A workspace can be supplied for immediate
    launchers; a QueuedRunCoordinator does not require one at submission time.
    """

    def __init__(
        self,
        instance: DagsterInstance,
        database: Database,
        targets: dict[str, Target],
        *,
        deployment: str,
        workspace=None,
    ):
        if not deployment:
            raise ValueError("A stable Dagster deployment identity is required")
        self.instance = instance
        self.database = database
        self.targets = targets
        self.deployment = deployment
        if workspace is None and not isinstance(instance.run_coordinator, QueuedRunCoordinator):
            raise ValueError("A workspace is required unless using QueuedRunCoordinator")
        # Queued submission records an enqueue event without accessing workspace.
        self.workspace = cast(BaseWorkspaceRequestContext, workspace)
        migrate(database, TRIGGER_SCHEMA)

    def run_id(self, key: str) -> str:
        if not key:
            raise ValueError("Caller submission key is required")
        return str(uuid5(NAMESPACE_URL, f"dagster:{self.deployment}:{key}"))

    def launch(self, request: dict) -> dict:
        key = request["submission_key"]
        target = self.targets[request["target"]]
        run_id = self.run_id(key)
        digest = fingerprint(
            {
                "target": request["target"],
                "config": request.get("config", {}),
                "tags": request.get("tags", {}),
                "cancel_on_parent": request.get("cancel_on_parent", False),
            }
        )
        # Serialize same-key concurrent submissions, including native queueing.
        # Dagster's own run-ID uniqueness covers a crash between DB transactions.
        with self.database.transaction() as tx:
            tx.execute(
                """INSERT INTO dagster_trigger_requests VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (deployment, submission_key) DO NOTHING""",
                (
                    self.deployment,
                    key,
                    digest,
                    run_id,
                    request.get("parent_id"),
                    1 if request.get("cancel_on_parent", False) else 0,
                ),
            )
            row = tx.execute(
                """SELECT digest FROM dagster_trigger_requests
                WHERE deployment=? AND submission_key=?""",
                (self.deployment, key),
            ).fetchone()
            if row[0] != digest:
                raise ConflictError("Dagster submission key reused with different input")
            run = self.instance.get_run_by_id(run_id)
            if run is None:
                recon = reconstructable(target.factory)
                job = recon.get_definition()
                remote = RemoteJobOrigin(
                    RemoteRepositoryOrigin(
                        RegisteredCodeLocationOrigin(target.location), target.repository
                    ),
                    job.name,
                )
                try:
                    run = self.instance.create_run_for_job(
                        job,
                        run_id=run_id,
                        run_config=request.get("config", {}),
                        tags={**request.get("tags", {}), "durable/request_digest": digest},
                        job_code_origin=recon.get_python_origin(),
                        remote_job_origin=remote,
                    )
                except DagsterRunAlreadyExists:
                    run = self.instance.get_run_by_id(run_id)
            if run is None or run.tags.get("durable/request_digest") != digest:
                raise ConflictError("Dagster run ID collision")
            if run.status in {DagsterRunStatus.NOT_STARTED, DagsterRunStatus.STARTING}:
                self.instance.submit_run(run_id, self.workspace)
        return {"run_id": run_id}

    def status(self, request: dict) -> dict:
        run = self.instance.get_run_by_id(self.run_id(request["submission_key"]))
        if run is None:
            raise ValueError("Unknown Dagster submission")
        return {"run_id": run.run_id, "status": run.status.value, "finished": run.is_finished}

    def cancel(self, request: dict) -> None:
        run_id = self.run_id(request["submission_key"])
        run = self.instance.get_run_by_id(run_id)
        if run is not None and not run.is_finished:
            self.instance.run_coordinator.cancel_run(run_id)

    def reconcile_cancellations(self, parent_status) -> int:
        """Run periodically for DBOS (and for hard-terminated Temporal parents)."""
        with self.database.transaction() as tx:
            parents = tx.execute(
                """SELECT submission_key, parent_id FROM dagster_trigger_requests
                WHERE deployment=? AND cancel_on_parent=1 AND parent_id IS NOT NULL""",
                (self.deployment,),
            ).fetchall()
        count = 0
        for key, parent in parents:
            if parent_status(parent) == Status.CANCELED:
                self.cancel({"submission_key": key})
                count += 1
        return count
