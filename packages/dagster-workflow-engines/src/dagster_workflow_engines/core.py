"""Stable submission identities and durable engine reconciliation."""

import time
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from workflow_ipc.database import Database
from workflow_ipc.faults import fault_point
from workflow_ipc.messages import ConflictError
from workflow_ipc.migrations import Migration, Schema, migrate

from dagster_workflow_engines.identity import (
    EngineIdentity,
    ExecutionId,
    SubmissionKey,
    engine_identity,
    execution_id,
    execution_id_for,
    submission_key,
)
from dagster_workflow_engines.reservation_protocol import (
    DeliveryPort,
    DigestMismatch,
    deliver,
    settle_reservation,
)
from dagster_workflow_engines.submission import Submission

__all__ = [
    "BINDINGS_SCHEMA",
    "Bindings",
    "Coordinator",
    "Engine",
    "Execution",
    "Reservation",
    "Status",
    "Submission",
]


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
class Execution:
    """The binding handle. Each field is parsed into its own identity role."""

    engine: EngineIdentity
    key: SubmissionKey
    execution_id: ExecutionId

    def __post_init__(self) -> None:
        engine_identity(self.engine)
        submission_key(self.key)
        execution_id(self.execution_id)


@dataclass(frozen=True)
class Reservation:
    """A committed binding paired with the immutable request it covers.

    ``Bindings`` creates one by reserving a new request, or by reading a stored
    request, always with the execution ID that was recorded for the key.
    Holding a reservation says nothing about whether the engine has accepted the
    request: the stored ``submitted`` bit is only the local record that this
    system once saw the engine's submit call return.
    """

    execution: Execution
    submission: Submission


class Engine(Protocol):
    identity: str

    def submit(self, execution_id: str, submission: Submission) -> None: ...
    def status(self, execution_id: str) -> Status: ...
    def result(self, execution_id: str) -> object: ...
    def cancel(self, execution_id: str) -> None: ...
    def close(self) -> None: ...


class Bindings:
    def __init__(self, database: Database):
        self.database = database
        migrate(database, BINDINGS_SCHEMA)

    def reserve(self, engine: str, key: str, submission: Submission) -> Reservation:
        """Commit the intent to submit, or find the earlier commit for this key.

        The stored request body and its digest come from one immutable byte
        sequence. A second reservation for the same key must have the same
        digest, and always returns the execution ID that was first recorded.
        """
        if not isinstance(submission, Submission):
            raise TypeError("reserve needs a Submission, not a raw request dict")
        if not engine or not key:
            raise ValueError("engine identity and caller submission key are required")
        identity, caller_key = engine_identity(engine), submission_key(key)
        request = submission.canonical_request
        digest = submission.digest
        with self.database.transaction() as tx:
            tx.execute(
                """INSERT INTO workflow_bindings
                (engine, submission_key, execution_id, digest, request, state)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (engine, submission_key) DO NOTHING""",
                (
                    identity,
                    caller_key,
                    execution_id_for(identity, caller_key),
                    digest,
                    request.decode(),
                    Status.PENDING,
                ),
            )
            row = tx.execute(
                """SELECT execution_id, digest FROM workflow_bindings
                WHERE engine=? AND submission_key=?""",
                (identity, caller_key),
            ).fetchone()
            # The first stored ID wins and a different request is refused; see
            # reservation_protocol.settle_reservation, which Nagini verifies.
            try:
                settled = settle_reservation(
                    execution_id(row[0]),
                    str(row[1]),
                    execution_id_for(identity, caller_key),
                    digest,
                )
            except DigestMismatch:
                raise ConflictError(
                    "Submission key reused with different workflow, queue, or input"
                ) from None
        return Reservation(Execution(identity, caller_key, execution_id(settled)), submission)

    def pending(self, engine: str) -> list[Reservation]:
        """Unfinished bindings, each replayed from its own stored request body."""
        identity = engine_identity(engine)
        with self.database.transaction() as tx:
            rows = tx.execute(
                """SELECT submission_key, execution_id, request FROM workflow_bindings
                WHERE engine=? AND state NOT IN (?, ?, ?) ORDER BY submission_key""",
                (identity, Status.SUCCEEDED, Status.FAILED, Status.CANCELED),
            ).fetchall()
        try:
            return [
                Reservation(
                    Execution(identity, submission_key(key), execution_id(eid)),
                    Submission.from_persisted(body),
                )
                for key, eid, body in rows
            ]
        except (ValueError, TypeError) as exc:
            raise RuntimeError("Corrupt persisted workflow binding") from exc

    def submitted(self, execution: Execution, *, mark: bool = False) -> bool:
        """Read, or with ``mark`` record, that an engine submit call returned.

        ``False`` does not mean the engine never accepted the request; a crash
        or lost response can leave an accepted execution unmarked. Only a
        reservation's stored execution ID makes the next send safe.
        """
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


class _ReservedDelivery(DeliveryPort):
    """The verified ``DeliveryPort`` over a real engine and the stored ``submitted`` bit.

    Each method checks the stage its contract assumes and moves ``stage`` only
    after its effect succeeded.
    """

    def __init__(self, engine: Engine, bindings: Bindings, reservation: Reservation) -> None:
        super().__init__()
        self._engine = engine
        self._bindings = bindings
        self._reservation = reservation
        # The one read of the stored bit; a recorded reservation starts at stage 2.
        if bindings.submitted(reservation.execution):
            self.stage = 2

    def _require(self, *stages: int) -> None:
        if self.stage not in stages:
            raise RuntimeError(f"Delivery step is out of order at stage {self.stage}")

    def recorded(self) -> bool:
        self._require(0, 2)
        return self.stage == 2

    def send(self) -> None:
        self._require(0)
        execution = self._reservation.execution
        self._engine.submit(execution.execution_id, self._reservation.submission)
        # Engine acceptance and the local submitted bit are different commits.
        fault_point("after_engine_accept_before_local_record")
        self.stage = 1

    def record(self) -> None:
        self._require(1)
        self._bindings.submitted(self._reservation.execution, mark=True)
        self.stage = 2


class Coordinator:
    def __init__(self, engine: Engine, bindings: Bindings):
        self.engine = engine
        self.bindings = bindings

    def submit(self, key: str, submission: Submission) -> Execution:
        # Reserve before contacting the engine. If the response is lost, the next
        # attempt uses the same ID; each backend must reject reuse, not start anew.
        return self._deliver(self.bindings.reserve(self.engine.identity, key, submission))

    def _deliver(self, reservation: Reservation) -> Execution:
        """Send a reserved request unless this system already saw a send return.

        The order is ``reservation_protocol.deliver``, which Nagini verifies: the
        local mark follows an engine call that returned, and is never written for
        a send that did not.
        """
        deliver(_ReservedDelivery(self.engine, self.bindings, reservation))
        return reservation.execution

    def status(self, execution: Execution) -> Status:
        self._check(execution)
        status = self.bindings.state(execution)
        if status.terminal:
            return status
        status = self.engine.status(execution.execution_id)
        self.bindings.record(execution, status)
        return status

    def result(self, execution: Execution) -> object:
        self._check(execution)
        return self.engine.result(execution.execution_id)

    def cancel(self, execution: Execution) -> None:
        self._check(execution)
        self.engine.cancel(execution.execution_id)

    def wait(
        self, execution: Execution, *, timeout: float | None = None, interval: float = 1
    ) -> object:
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
        for reservation in self.bindings.pending(self.engine.identity):
            execution = self._deliver(reservation)
            outcomes[execution.key] = self.status(execution)
        return outcomes

    def close(self) -> None:
        self.engine.close()

    def _check(self, execution: Execution) -> None:
        if execution.engine != self.engine.identity:
            raise ValueError("Execution belongs to a different engine deployment")
