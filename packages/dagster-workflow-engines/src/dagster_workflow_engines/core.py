"""Stable submission identities and durable engine reconciliation."""

import json
import time
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any, Protocol

from workflow_ipc.database import Database
from workflow_ipc.faults import fault_point
from workflow_ipc.messages import ConflictError, canonical_json, fingerprint
from workflow_ipc.migrations import Migration, Schema, migrate


def _create_bindings(tx) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS workflow_bindings (
        engine TEXT NOT NULL, submission_key TEXT NOT NULL,
        execution_id TEXT NOT NULL UNIQUE, digest TEXT NOT NULL, request TEXT NOT NULL,
        state TEXT NOT NULL, submitted INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (engine, submission_key)
    )""")


def _record_dagster_application(tx) -> None:
    """Remember that a terminal engine result was written into Dagster.

    Reconciliation uses this bit so a later pass does not reopen every finished
    run. The bit stays unset when Dagster was unavailable, so that pass retries.
    """
    tx.execute(
        """ALTER TABLE workflow_bindings
        ADD COLUMN dagster_applied INTEGER NOT NULL DEFAULT 0"""
    )


BINDINGS_SCHEMA = Schema(
    "dagster_workflow_engines.bindings",
    (Migration(1, _create_bindings), Migration(2, _record_dagster_application)),
)


class Status(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELED = "canceled"
    UNKNOWN = "unknown"

    @property
    def terminal(self) -> bool:
        return self in {self.SUCCEEDED, self.FAILED, self.CANCELED}


@dataclass(frozen=True)
class Submission:
    workflow: str
    payload: dict[str, Any]
    queue: str = "dagster"

    def __post_init__(self):
        if not self.workflow or not self.queue:
            raise ValueError("workflow and queue are required")
        canonical_json(self.payload)


@dataclass(frozen=True)
class Execution:
    engine: str
    key: str
    execution_id: str


class Engine(Protocol):
    identity: str

    def submit(self, execution_id: str, submission: Submission) -> None: ...
    def status(self, execution_id: str) -> Status: ...
    def result(self, execution_id: str) -> Any: ...
    def cancel(self, execution_id: str) -> None: ...
    def close(self) -> None: ...


class Bindings:
    def __init__(self, database: Database):
        self.database = database
        migrate(database, BINDINGS_SCHEMA)

    def reserve(self, engine: str, key: str, request: dict) -> Execution:
        if not engine or not key:
            raise ValueError("engine identity and caller submission key are required")
        digest = fingerprint(request)
        execution_id = "dw-" + fingerprint([engine, key])
        with self.database.transaction() as tx:
            tx.execute(
                """INSERT INTO workflow_bindings
                (engine, submission_key, execution_id, digest, request, state)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (engine, submission_key) DO NOTHING""",
                (
                    engine,
                    key,
                    execution_id,
                    digest,
                    canonical_json(request).decode(),
                    Status.PENDING,
                ),
            )
            row = tx.execute(
                """SELECT execution_id, digest FROM workflow_bindings
                WHERE engine=? AND submission_key=?""",
                (engine, key),
            ).fetchone()
            if row[1] != digest:
                raise ConflictError(
                    "Submission key reused with different workflow, queue, or input"
                )
        return Execution(engine, key, row[0])

    def pending(self, engine: str) -> list[tuple[Execution, Submission]]:
        with self.database.transaction() as tx:
            rows = tx.execute(
                """SELECT submission_key, execution_id, request FROM workflow_bindings
                WHERE engine=? AND state NOT IN (?, ?, ?) ORDER BY submission_key""",
                (engine, Status.SUCCEEDED, Status.FAILED, Status.CANCELED),
            ).fetchall()
        try:
            return [
                (Execution(engine, key, eid), Submission(**json.loads(body)))
                for key, eid, body in rows
            ]
        except (ValueError, TypeError) as exc:
            raise RuntimeError("Corrupt persisted workflow binding") from exc

    def submitted(self, execution: Execution, *, mark: bool = False) -> bool:
        with self.database.transaction() as tx:
            if mark:
                tx.execute(
                    "UPDATE workflow_bindings SET submitted=1 WHERE execution_id=?",
                    (execution.execution_id,),
                )
            row = tx.execute(
                "SELECT submitted FROM workflow_bindings WHERE execution_id=?",
                (execution.execution_id,),
            ).fetchone()
            if row is None:
                raise ValueError("Unknown execution binding")
            return bool(row[0])

    def state(self, execution: Execution) -> Status:
        with self.database.transaction() as tx:
            row = tx.execute(
                "SELECT state FROM workflow_bindings WHERE execution_id=?",
                (execution.execution_id,),
            ).fetchone()
            if row is None:
                raise ValueError("Unknown execution binding")
            return Status(row[0])

    def mark_dagster_applied(self, execution: Execution) -> None:
        """Record that Dagster already shows this binding's terminal state."""
        with self.database.transaction() as tx:
            tx.execute(
                """UPDATE workflow_bindings SET dagster_applied=1
                WHERE engine=? AND submission_key=? AND state IN (?, ?, ?)""",
                (
                    execution.engine,
                    execution.key,
                    Status.SUCCEEDED,
                    Status.FAILED,
                    Status.CANCELED,
                ),
            )

    def record(self, execution: Execution, status: Status) -> None:
        with self.database.transaction() as tx:
            tx.execute(
                """UPDATE workflow_bindings SET state=? WHERE engine=? AND submission_key=?
                AND state NOT IN (?, ?, ?)""",
                (
                    status,
                    execution.engine,
                    execution.key,
                    Status.SUCCEEDED,
                    Status.FAILED,
                    Status.CANCELED,
                ),
            )


class Coordinator:
    def __init__(self, engine: Engine, bindings: Bindings):
        self.engine = engine
        self.bindings = bindings

    def submit(self, key: str, submission: Submission) -> Execution:
        # Reserve before contacting the engine. If the response is lost, the next
        # attempt uses the same ID; each backend must reject reuse, not start anew.
        execution = self.bindings.reserve(self.engine.identity, key, asdict(submission))
        if not self.bindings.submitted(execution):
            self.engine.submit(execution.execution_id, submission)
            # Engine acceptance and the local submitted bit are different commits.
            fault_point("after_engine_accept_before_local_record")
            self.bindings.submitted(execution, mark=True)
        return execution

    def status(self, execution: Execution) -> Status:
        self._check(execution)
        status = self.bindings.state(execution)
        if status.terminal:
            return status
        status = self.engine.status(execution.execution_id)
        self.bindings.record(execution, status)
        return status

    def result(self, execution: Execution) -> Any:
        self._check(execution)
        return self.engine.result(execution.execution_id)

    def cancel(self, execution: Execution) -> None:
        self._check(execution)
        self.engine.cancel(execution.execution_id)

    def wait(
        self, execution: Execution, *, timeout: float | None = None, interval: float = 1
    ) -> Any:
        """Blocking helper for ops/clients; use native timers in durable workflows."""
        if interval <= 0 or (timeout is not None and timeout < 0):
            raise ValueError("Invalid wait timeout or interval")
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.status(execution).terminal:
                return self.result(execution)
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(execution.execution_id)
            time.sleep(interval)

    def reconcile(self) -> dict[str, Status]:
        # Also retries reserved-but-never-submitted intents. Never mint a new ID.
        outcomes = {}
        for execution, submission in self.bindings.pending(self.engine.identity):
            if not self.bindings.submitted(execution):
                self.engine.submit(execution.execution_id, submission)
                self.bindings.submitted(execution, mark=True)
            outcomes[execution.key] = self.status(execution)
        return outcomes

    def close(self) -> None:
        self.engine.close()

    def _check(self, execution: Execution) -> None:
        if execution.engine != self.engine.identity:
            raise ValueError("Execution belongs to a different engine deployment")
