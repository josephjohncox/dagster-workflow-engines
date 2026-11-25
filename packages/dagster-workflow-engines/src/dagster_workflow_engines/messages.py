"""Arrow control messages for either Flight mode or a durable mailbox."""

import hashlib
from contextlib import suppress
from dataclasses import asdict

from workflow_ipc.database import Database
from workflow_ipc.mailbox import Mailbox, StaleLeaseError
from workflow_ipc.messages import ConflictError, Envelope, decode, encode
from workflow_ipc.migrations import Migration, Schema, migrate

from dagster_workflow_engines.core import Coordinator, Execution, Submission


def _create_control_replies(tx) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS workflow_control_replies (
        handler TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
        reply BLOB, PRIMARY KEY (handler, message_id)
    )""")


CONTROL_SCHEMA = Schema(
    "dagster_workflow_engines.control_replies",
    (Migration(1, _create_control_replies),),
)


class ControlHandler:
    """Persist replies before acknowledging processing; replay returns the same reply.

    Commands: workflow.submit.v1 (Submission JSON), workflow.status.v1 and
    workflow.cancel.v1 (Execution JSON). The envelope carries the caller's key.
    """

    def __init__(self, coordinator: Coordinator, database: Database):
        self.coordinator = coordinator
        self.database = database
        migrate(database, CONTROL_SCHEMA)

    def __call__(self, message: Envelope) -> Envelope:
        body = encode(message)
        digest = hashlib.sha256(body).hexdigest()
        identity = self.coordinator.engine.identity
        with self.database.transaction() as tx:
            tx.execute(
                """INSERT INTO workflow_control_replies VALUES (?, ?, ?, NULL)
                ON CONFLICT (handler, message_id) DO NOTHING""",
                (identity, message.message_id, digest),
            )
            row = tx.execute(
                """SELECT digest, reply FROM workflow_control_replies
                WHERE handler=? AND message_id=?""",
                (identity, message.message_id),
            ).fetchone()
        if row[0] != digest:
            raise ConflictError("Control message ID reused with different content")
        if row[1] is not None:
            return decode(bytes(row[1]))
        value = message.json_value()
        if message.kind == "workflow.submit.v1":
            execution = self.coordinator.submit(message.submission_key, Submission.from_wire(value))
            result = asdict(execution)
        elif message.kind in {"workflow.status.v1", "workflow.cancel.v1"}:
            execution = Execution(**value)
            if message.kind == "workflow.cancel.v1":
                if not self.coordinator.status(execution).terminal:
                    self.coordinator.cancel(execution)
                result = {"execution_id": execution.execution_id, "cancel_requested": True}
            else:
                result = {
                    "execution_id": execution.execution_id,
                    "status": self.coordinator.status(execution).value,
                }
        else:
            raise ValueError(f"Unknown control message kind: {message.kind}")
        reply = Envelope.json(
            "workflow.reply.v1",
            message.submission_key,
            result,
            message_id=hashlib.sha256((message.message_id + ":reply").encode()).hexdigest(),
            created_at=message.created_at,
            correlation_id=message.correlation_id or message.message_id,
            causation_id=message.message_id,
        )
        with self.database.transaction() as tx:
            tx.execute(
                """UPDATE workflow_control_replies SET reply=?
                WHERE handler=? AND message_id=? AND reply IS NULL""",
                (encode(reply), identity, message.message_id),
            )
            row = tx.execute(
                """SELECT digest, reply FROM workflow_control_replies
                WHERE handler=? AND message_id=?""",
                (identity, message.message_id),
            ).fetchone()
            if row[0] != digest:
                raise ConflictError("Concurrent control message identity collision")
            return decode(bytes(row[1]))


def process_one(inbox: Mailbox, handler: ControlHandler, replies: Mailbox) -> bool:
    delivery = inbox.claim()
    if delivery is None:
        return False
    try:
        reply = handler(delivery.message)
        replies.put(reply)
        inbox.ack(delivery)
    except Exception:
        # Another consumer may own an expired lease; never acknowledge its lease.
        with suppress(StaleLeaseError):
            inbox.retry(delivery, delay=1)
        raise
    return True
