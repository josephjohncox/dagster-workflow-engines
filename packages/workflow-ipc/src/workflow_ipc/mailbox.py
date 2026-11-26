"""Durable receipt, leased processing, and explicit acknowledgement."""

import hashlib
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import NewType
from uuid import uuid4

from workflow_ipc.database import Database
from workflow_ipc.faults import fault_point
from workflow_ipc.messages import ConflictError, Envelope, decode, encode
from workflow_ipc.migrations import Migration, Schema, migrate
from workflow_ipc.outbox_protocol import OutboxPort, dispatch
from workflow_ipc.receipts import DurableReceipt, Receipt, require_durable


def _create_messages(tx) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS workflow_messages (
        mailbox TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
        body BLOB NOT NULL, available_at DOUBLE PRECISION NOT NULL,
        lease_until DOUBLE PRECISION, token TEXT, attempts INTEGER NOT NULL DEFAULT 0,
        done INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (mailbox, message_id)
    )""")


MAILBOX_SCHEMA = Schema(
    "workflow_ipc.mailbox",
    (Migration(1, _create_messages),),
)


class StaleLeaseError(RuntimeError):
    pass


LeaseToken = NewType("LeaseToken", str)


@dataclass(frozen=True)
class Delivery:
    message: Envelope
    token: LeaseToken
    attempts: int


class Mailbox:
    def __init__(self, database: Database, name: str):
        if not name:
            raise ValueError("Mailbox name is required")
        self.database = database
        self.name = name
        migrate(database, MAILBOX_SCHEMA)

    def put(self, message: Envelope) -> bool:
        """Return only after durable receipt; False means an identical duplicate."""
        body = encode(message)
        digest = hashlib.sha256(body).hexdigest()
        with self.database.transaction() as tx:
            row = tx.execute(
                """INSERT INTO workflow_messages
                (mailbox, message_id, digest, body, available_at) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (mailbox, message_id) DO NOTHING RETURNING message_id""",
                (self.name, message.message_id, digest, body, time.time()),
            ).fetchone()
            existing = tx.execute(
                "SELECT digest FROM workflow_messages WHERE mailbox=? AND message_id=?",
                (self.name, message.message_id),
            ).fetchone()
            if existing[0] != digest:
                raise ConflictError(f"Message ID reused: {message.message_id}")
            inserted = row is not None
        fault_point("after_inbox_commit_before_receipt")
        return inserted

    def claim(self, *, lease_seconds: float = 60) -> Delivery | None:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        now = time.time()
        with self.database.transaction() as tx:
            suffix = " FOR UPDATE SKIP LOCKED" if self.database.postgres else ""
            row = tx.execute(
                """SELECT message_id, body, attempts FROM workflow_messages
                WHERE mailbox=? AND done=0 AND available_at<=?
                AND (lease_until IS NULL OR lease_until<=?)
                ORDER BY available_at, message_id LIMIT 1"""
                + suffix,
                (self.name, now, now),
            ).fetchone()
            if row is None:
                return None
            token = LeaseToken(str(uuid4()))
            tx.execute(
                """UPDATE workflow_messages SET token=?, lease_until=?, attempts=attempts+1
                WHERE mailbox=? AND message_id=?""",
                (token, now + lease_seconds, self.name, row[0]),
            )
            delivery = Delivery(decode(bytes(row[1])), token, row[2] + 1)
        fault_point("after_claim_commit_before_return")
        return delivery

    def ack(self, delivery: Delivery) -> None:
        self._finish(delivery, done=True, delay=0)

    def _ack_after_durable_receipt(self, delivery: Delivery, receipt: DurableReceipt) -> None:
        if receipt.message_id != delivery.message.message_id:
            raise ValueError("Receipt identity mismatch")
        self._finish(delivery, done=True, delay=0)

    def retry(self, delivery: Delivery, *, delay: float = 0) -> None:
        if delay < 0:
            raise ValueError("delay cannot be negative")
        self._finish(delivery, done=False, delay=delay)

    def _finish(self, delivery: Delivery, *, done: bool, delay: float) -> None:
        now = time.time()
        with self.database.transaction() as tx:
            row = tx.execute(
                """UPDATE workflow_messages SET done=?, available_at=?, token=NULL, lease_until=NULL
                WHERE mailbox=? AND message_id=? AND token=? AND done=0 AND lease_until>?
                RETURNING message_id""",
                (
                    1 if done else 0,
                    now + delay,
                    self.name,
                    delivery.message.message_id,
                    delivery.token,
                    now,
                ),
            ).fetchone()
            if row is None:
                raise StaleLeaseError("The processing lease expired or was replaced")


class _OutboxDispatch(OutboxPort):
    """Runs the verified ``dispatch`` sequence over a real outbox and send function.

    Each method checks the stage that its contract in ``outbox_protocol`` assumes
    and moves ``stage`` only after its effect succeeded, so a failure leaves the
    stage it started in.
    """

    def __init__(
        self, outbox: "Mailbox", send: Callable[[Envelope], Receipt], lease_seconds: float
    ) -> None:
        super().__init__()
        self._outbox = outbox
        self._send = send
        self._lease_seconds = lease_seconds
        self._delivery: Delivery | None = None
        self._receipt: object = None
        self._durable: DurableReceipt | None = None

    def _delivery_at(self, *stages: int) -> Delivery:
        if self.stage not in stages or self._delivery is None:
            raise RuntimeError(f"Outbox step is out of order at stage {self.stage}")
        return self._delivery

    def claim(self) -> bool:
        if self.stage != 0:
            raise RuntimeError(f"Outbox step is out of order at stage {self.stage}")
        delivery = self._outbox.claim(lease_seconds=self._lease_seconds)
        if delivery is None:
            return False
        self._delivery = delivery
        self.stage = 1
        return True

    def send(self) -> None:
        delivery = self._delivery_at(1)
        self._receipt = self._send(delivery.message)
        self.stage = 2

    def confirm(self) -> None:
        delivery = self._delivery_at(2)
        durable = require_durable(self._receipt, delivery.message.message_id)
        fault_point("after_durable_receipt_before_outbox_ack")
        self._durable = durable
        self.stage = 3

    def ack(self) -> None:
        delivery = self._delivery_at(3)
        if self._durable is None:
            raise RuntimeError("No durable receipt was accepted")
        self._outbox._ack_after_durable_receipt(delivery, self._durable)
        self.stage = 4

    def retry(self) -> None:
        delivery = self._delivery_at(1, 2, 3)
        try:
            self._outbox.retry(delivery)
        except Exception:
            self.stage = 6
            raise
        self.stage = 5


def dispatch_one(
    outbox: Mailbox, send: Callable[[Envelope], Receipt], *, lease_seconds: float = 60
) -> bool:
    """A lost receipt causes redelivery, never deletion before send succeeds.

    Use a durable receiver for end-to-end durable delivery. Direct Flight receipt
    is not a durable handoff. The order of claim, send, receipt check and
    acknowledgement is ``outbox_protocol.dispatch``, which Nagini verifies.
    """
    return dispatch(_OutboxDispatch(outbox, send, lease_seconds))
