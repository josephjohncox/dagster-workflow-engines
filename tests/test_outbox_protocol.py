"""The outbox sequence that Nagini verifies is the one dispatch_one executes."""

import pytest
from workflow_ipc import mailbox as mailbox_module
from workflow_ipc import outbox_protocol
from workflow_ipc.faults import clear_fault_hooks, install_fault_hook
from workflow_ipc.mailbox import Mailbox, StaleLeaseError, _OutboxDispatch, dispatch_one
from workflow_ipc.messages import Envelope
from workflow_ipc.outbox_protocol import receipt_acceptable
from workflow_ipc.receipts import Receipt

from tests.durable_database import durable_db

assert durable_db


@pytest.fixture(autouse=True)
def no_fault_hooks():
    clear_fault_hooks()
    yield
    clear_fault_hooks()


@pytest.fixture
def outbox(durable_db, monkeypatch):
    box = Mailbox(durable_db, "outbox")
    box.put(Envelope.json("signal", "key", {}, message_id="m-1"))
    events: list[str] = []
    for name in ("claim", "retry", "ack", "_ack_after_durable_receipt"):
        original = getattr(Mailbox, name)

        def recorded(self, *args, _name=name, _original=original, **kwargs):
            events.append(_name)
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(Mailbox, name, recorded)
    return box, events


def test_dispatch_one_runs_the_verified_sequence(outbox, monkeypatch):
    box, _events = outbox
    calls = []
    real = outbox_protocol.dispatch
    assert vars(mailbox_module)["dispatch"] is real

    def recording(port):
        calls.append(type(port))
        return real(port)

    monkeypatch.setattr(mailbox_module, "dispatch", recording)
    assert dispatch_one(box, lambda m: Receipt(m.message_id, True))
    assert calls == [_OutboxDispatch]
    assert issubclass(_OutboxDispatch, outbox_protocol.OutboxPort)


def test_success_acknowledges_after_the_send_and_only_through_the_receipt_gate(outbox):
    box, events = outbox
    order = []

    def send(message):
        order.append("send")
        return Receipt(message.message_id, True)

    assert dispatch_one(box, send)
    assert order == ["send"]
    assert events == ["claim", "_ack_after_durable_receipt"]


@pytest.mark.parametrize(
    "result",
    [Receipt("m-1", False), Receipt("other", True), "not a receipt", None],
)
def test_a_receipt_that_fails_the_gate_releases_and_never_acknowledges(outbox, result):
    box, events = outbox
    with pytest.raises((ValueError, TypeError)):
        dispatch_one(box, lambda _m: result)
    assert "retry" in events
    assert "_ack_after_durable_receipt" not in events


def test_send_failure_releases_and_never_acknowledges(outbox):
    box, events = outbox

    def lost(_m):
        raise ConnectionError("response lost")

    with pytest.raises(ConnectionError):
        dispatch_one(box, lost)
    assert events[-1] == "retry" and "_ack_after_durable_receipt" not in events


def test_failure_between_receipt_and_ack_releases_the_item(outbox):
    box, events = outbox

    def crash(_name):
        raise OSError("injected at the crash seam")

    install_fault_hook("after_durable_receipt_before_outbox_ack", crash)
    with pytest.raises(OSError, match="injected"):
        dispatch_one(box, lambda m: Receipt(m.message_id, True))
    assert events[-1] == "retry" and "_ack_after_durable_receipt" not in events
    clear_fault_hooks()
    assert dispatch_one(box, lambda m: Receipt(m.message_id, True))


def test_a_failed_release_keeps_the_original_failure_visible_as_the_cause(outbox, monkeypatch):
    box, _events = outbox

    def failing_retry(self, delivery, **kwargs):
        raise StaleLeaseError("lease replaced")

    monkeypatch.setattr(Mailbox, "retry", failing_retry)

    def lost(_m):
        raise ConnectionError("response lost")

    with pytest.raises(StaleLeaseError) as raised:
        dispatch_one(box, lost)
    assert isinstance(raised.value.__context__, ConnectionError)


def test_empty_outbox_does_nothing(durable_db):
    assert dispatch_one(Mailbox(durable_db, "empty"), lambda _m: Receipt("x", True)) is False


def test_adapter_refuses_out_of_order_steps(durable_db):
    box = Mailbox(durable_db, "outbox")
    box.put(Envelope.json("signal", "key", {}, message_id="m-1"))
    port = _OutboxDispatch(box, lambda m: Receipt(m.message_id, True), 60)
    assert port.stage == 0
    for step in (port.send, port.confirm, port.ack, port.retry):
        with pytest.raises(RuntimeError, match="out of order"):
            step()
    assert port.claim() and port.stage == 1
    with pytest.raises(RuntimeError, match="out of order"):
        port.claim()
    with pytest.raises(RuntimeError, match="out of order"):
        port.ack()  # a claimed item cannot be acknowledged without a receipt
    port.send()
    with pytest.raises(RuntimeError, match="out of order"):
        port.ack()  # nor with a receipt that was not confirmed
    port.confirm()
    assert port.stage == 3
    port.ack()
    assert port.stage == 4
    with pytest.raises(RuntimeError, match="out of order"):
        port.retry()


def test_adapter_failure_leaves_the_stage_it_started_in(durable_db):
    box = Mailbox(durable_db, "outbox")
    box.put(Envelope.json("signal", "key", {}, message_id="m-1"))
    port = _OutboxDispatch(box, lambda _m: Receipt("other", True), 60)
    assert port.claim()
    port.send()
    with pytest.raises(ValueError, match="identity"):
        port.confirm()
    assert port.stage == 2


def test_receipt_gate_decision_matches_an_independent_table():
    eligible = 0
    for is_receipt in (False, True):
        for same in (False, True):
            for durable in (False, True):
                expected = is_receipt and same and durable
                assert receipt_acceptable(is_receipt, same, durable) is expected
                eligible += expected
    assert eligible == 1
