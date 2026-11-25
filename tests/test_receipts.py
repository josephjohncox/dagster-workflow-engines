"""An outbox acknowledges only a validated durable receipt for the same message."""

import json
import time

import pytest
from workflow_ipc.mailbox import Mailbox, StaleLeaseError, dispatch_one
from workflow_ipc.messages import Envelope
from workflow_ipc.receipts import Receipt, decode_receipt, require_durable

from tests.durable_database import durable_db

assert durable_db


def untyped_receipt(message_id: str, durable: object) -> Receipt:
    """A receipt a custom sender could build despite the annotation."""
    fields = {"message_id": message_id, "durable": durable}
    return Receipt(**json.loads(json.dumps(fields)))


@pytest.fixture
def outbox(durable_db):
    box = Mailbox(durable_db, "outbox")
    box.put(Envelope.json("signal", "key", {}, message_id="m-1"))
    return box


def still_pending(box) -> bool:
    delivery = box.claim()
    if delivery is None:
        return False
    box.retry(delivery)
    return True


@pytest.mark.parametrize(
    "receipt",
    [
        Receipt("m-1", False),
        Receipt("other", True),
        untyped_receipt("m-1", 1),
        untyped_receipt("m-1", "true"),
        {"message_id": "m-1", "durable": True},
        None,
    ],
)
def test_outbox_keeps_the_message_unless_the_receipt_is_valid_and_durable(outbox, receipt):
    with pytest.raises((ValueError, TypeError)):
        dispatch_one(outbox, lambda _message: receipt)
    assert still_pending(outbox)


def test_outbox_acknowledges_a_matching_durable_receipt(outbox):
    assert dispatch_one(outbox, lambda message: Receipt(message.message_id, True))
    assert not still_pending(outbox)


def test_send_failure_keeps_the_message(outbox):
    def lost(_message):
        raise ConnectionError("response lost")

    with pytest.raises(ConnectionError):
        dispatch_one(outbox, lost)
    assert still_pending(outbox)


def test_require_durable_returns_the_checked_message_identity():
    assert require_durable(Receipt("m", True), "m").message_id == "m"


def test_receipt_decoder_accepts_exactly_the_two_field_v1_shape():
    assert decode_receipt(b'{"durable":true,"message_id":"m"}') == Receipt("m", True)
    assert decode_receipt(b'{"durable":false,"message_id":"m"}') == Receipt("m", False)
    for body in (
        b"not json",
        b"[]",
        b'{"message_id":"m"}',
        b'{"message_id":"m","durable":true,"extra":1}',
        b'{"message_id":"m","durable":1}',
        b'{"message_id":"m","durable":"true"}',
        b'{"message_id":7,"durable":true}',
        json.dumps(["m", True]).encode(),
    ):
        with pytest.raises(RuntimeError, match="Malformed delivery receipt"):
            decode_receipt(body)


def test_lease_is_stale_exactly_at_its_deadline(durable_db, monkeypatch):
    box = Mailbox(durable_db, "deadline")
    box.put(Envelope.json("signal", "key", {}, message_id="m-1"))
    start = time.time() + 1000
    clock = [start]
    monkeypatch.setattr("workflow_ipc.mailbox.time.time", lambda: clock[0])
    delivery = box.claim(lease_seconds=10)
    assert delivery is not None
    clock[0] = start + 10  # lease_until > now is required, so the deadline itself is stale
    with pytest.raises(StaleLeaseError):
        box.ack(delivery)
    clock[0] = start + 10.5
    replacement = box.claim(lease_seconds=10)
    assert replacement is not None and replacement.token != delivery.token
    clock[0] = start + 11
    with pytest.raises(StaleLeaseError):
        box.ack(delivery)
    box.ack(replacement)
