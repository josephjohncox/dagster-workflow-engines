import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
from workflow_ipc.database import Database
from workflow_ipc.flight import MessageClient, MessageServer, Receipt
from workflow_ipc.mailbox import Mailbox, StaleLeaseError, dispatch_one
from workflow_ipc.messages import ConflictError, Envelope, decode, encode


@pytest.fixture
def db(tmp_path):
    return Database(f"sqlite:///{tmp_path}/messages.db")


def test_arrow_roundtrip_and_version():
    message = Envelope.json("start", "request-1", {"n": 3})
    assert decode(encode(message)) == message
    with pytest.raises(ValueError):
        replace(message, version=2)
    with pytest.raises(ValueError):
        decode(encode(message), max_bytes=1)


def test_durable_receipt_duplicate_and_conflict(db):
    message = Envelope.json("start", "key", {})
    mailbox = Mailbox(db, "inbox")
    assert mailbox.put(message)
    assert not mailbox.put(message)
    with pytest.raises(ConflictError):
        mailbox.put(replace(message, payload=b"changed"))
    reopened = Mailbox(Database(db.url), "inbox")
    delivery = reopened.claim()
    assert delivery is not None
    assert delivery.message == message
    reopened.ack(delivery)
    assert reopened.claim() is None
    assert not reopened.put(message)  # completed identities are retained


def test_lease_expiration_fences_old_worker(db):
    box = Mailbox(db, "inbox")
    box.put(Envelope.json("event", "key", {}))
    first = box.claim(lease_seconds=0.01)
    assert first is not None
    time.sleep(0.02)
    second = box.claim()
    assert second is not None
    assert second.attempts == 2
    with pytest.raises(StaleLeaseError):
        box.ack(first)
    box.ack(second)


def test_concurrent_claims_and_puts(db):
    box = Mailbox(db, "inbox")
    message = Envelope.json("event", "key", {})
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sum(pool.map(lambda _: box.put(message), range(20))) == 1
        claims = list(pool.map(lambda _: box.claim(), range(20)))
    assert len([claim for claim in claims if claim]) == 1


def test_lost_receipt_redelivery_is_deduplicated(db):
    outbox, inbox = Mailbox(db, "outbox"), Mailbox(db, "inbox")
    message = Envelope.json("signal", "key", {})
    outbox.put(message)

    def lose_response(item):
        inbox.put(item)
        raise ConnectionError("response lost after receiver committed")

    with pytest.raises(ConnectionError):
        dispatch_one(outbox, lose_response)

    def deliver(item):
        assert not inbox.put(item)
        return Receipt(item.message_id, True)

    assert dispatch_one(outbox, deliver)
    assert outbox.claim() is None
    delivery = inbox.claim()
    assert delivery is not None
    inbox.ack(delivery)
    assert inbox.claim() is None


@pytest.mark.flight
@pytest.mark.parametrize("durable", [False, True])
def test_real_flight_delivery(db, durable):
    received = []
    inbox = Mailbox(db, "flight") if durable else None
    server = MessageServer(inbox=inbox, handler=None if durable else received.append)
    client = MessageClient(f"grpc://127.0.0.1:{server.port}")
    try:
        message = Envelope.json("signal", "key", {"value": 1})
        assert client.send(message) == Receipt(message.message_id, durable)
        if durable:
            assert inbox is not None
            assert client.send(message).durable
            delivery = inbox.claim()
            assert delivery is not None
            assert delivery.message == message
            assert inbox.claim() is None
        else:
            assert received == [message]
    finally:
        client.close()
        server.shutdown()
