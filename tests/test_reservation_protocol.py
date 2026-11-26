"""The reservation and delivery sequence that Nagini verifies is the one the coordinator runs."""

import pytest
from dagster_workflow_engines import core, reservation_protocol
from dagster_workflow_engines.core import (
    Bindings,
    Coordinator,
    Status,
    Submission,
    _ReservedDelivery,
)
from dagster_workflow_engines.reservation_protocol import DigestMismatch, settle_reservation
from workflow_ipc.database import Database
from workflow_ipc.faults import clear_fault_hooks, install_fault_hook
from workflow_ipc.messages import ConflictError

from tests.test_core import MemoryEngine


@pytest.fixture(autouse=True)
def no_fault_hooks():
    clear_fault_hooks()
    yield
    clear_fault_hooks()


@pytest.fixture
def parts(tmp_path, monkeypatch):
    engine = MemoryEngine()
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    events: list[str] = []
    submit, submitted = engine.submit, Bindings.submitted

    def recording_submit(execution_id, submission):
        events.append("engine.submit")
        submit(execution_id, submission)

    def recording_submitted(self, execution, *, mark=False):
        events.append("mark" if mark else "read")
        return submitted(self, execution, mark=mark)

    engine.submit = recording_submit
    monkeypatch.setattr(Bindings, "submitted", recording_submitted)
    return Coordinator(engine, bindings), engine, bindings, events


def test_submit_reserves_sends_then_marks(parts):
    coordinator, engine, _bindings, events = parts
    coordinator.submit("key", Submission("work", {"n": 1}))
    assert events == ["read", "engine.submit", "mark"]
    assert len(engine.executions) == 1


def test_a_recorded_reservation_is_not_sent_again(parts):
    coordinator, engine, _bindings, events = parts
    submission = Submission("work", {"n": 1})
    execution = coordinator.submit("key", submission)
    events.clear()
    assert coordinator.submit("key", submission) == execution
    assert events == ["read"] and len(engine.executions) == 1


def test_a_failed_send_is_not_recorded_and_is_retried_under_the_same_id(parts):
    coordinator, engine, bindings, events = parts
    engine.lose_response = True
    with pytest.raises(ConnectionError):
        coordinator.submit("key", Submission("work", {"n": 1}))
    assert "mark" not in events
    [reservation] = bindings.pending(engine.identity)
    assert bindings.submitted(reservation.execution) is False
    again = coordinator.submit("key", Submission("work", {"n": 1}))
    assert again == reservation.execution and len(engine.executions) == 1
    assert events[-1] == "mark"


def test_a_crash_between_the_engine_call_and_the_record_leaves_it_unrecorded(parts):
    coordinator, engine, bindings, events = parts

    def crash(_name):
        raise OSError("injected at the crash seam")

    install_fault_hook("after_engine_accept_before_local_record", crash)
    with pytest.raises(OSError, match="injected"):
        coordinator.submit("key", Submission("work", {"n": 1}))
    assert events == ["read", "engine.submit"]
    assert len(engine.executions) == 1  # the engine may already hold it
    [reservation] = bindings.pending(engine.identity)
    assert bindings.submitted(reservation.execution) is False
    clear_fault_hooks()
    assert coordinator.reconcile() == {"key": Status.RUNNING}
    assert len(engine.executions) == 1 and bindings.submitted(reservation.execution)


def test_reconcile_sends_through_the_same_verified_function(parts, monkeypatch):
    coordinator, _engine, bindings, _events = parts
    bindings.reserve(coordinator.engine.identity, "key", Submission("work", {"n": 1}))
    calls = []
    real = reservation_protocol.deliver

    def recording(port):
        calls.append(type(port))
        return real(port)

    monkeypatch.setattr(core, "deliver", recording)
    coordinator.reconcile()
    assert calls == [_ReservedDelivery]


def test_reserve_uses_the_verified_settlement(parts, monkeypatch):
    _coordinator, engine, bindings, _events = parts
    seen = []
    real = reservation_protocol.settle_reservation

    def recording(*args):
        seen.append(args)
        return real(*args)

    monkeypatch.setattr(core, "settle_reservation", recording)
    submission = Submission("work", {"n": 1})
    bindings.reserve(engine.identity, "key", submission)
    bindings.reserve(engine.identity, "key", submission)
    first, second = seen
    assert first[1] == second[1] == submission.digest
    assert first[0] == first[2] == second[0] == second[2]  # a new row stores the derived ID


def test_settlement_keeps_the_stored_id_and_refuses_a_different_digest():
    assert settle_reservation("stored", "d1", "derived", "d1") == "stored"
    with pytest.raises(DigestMismatch):
        settle_reservation("stored", "d1", "derived", "d2")


def test_a_different_request_is_a_conflict_without_touching_the_row(parts):
    coordinator, engine, bindings, _events = parts
    first = coordinator.submit("key", Submission("work", {"n": 1}))
    with pytest.raises(ConflictError):
        bindings.reserve(engine.identity, "key", Submission("work", {"n": 2}))
    assert coordinator.submit("key", Submission("work", {"n": 1})) == first


def test_the_adapter_refuses_out_of_order_steps(parts):
    _coordinator, engine, bindings, _events = parts
    reservation = bindings.reserve(engine.identity, "key", Submission("work", {"n": 1}))
    port = _ReservedDelivery(engine, bindings, reservation)
    with pytest.raises(RuntimeError, match="out of order"):
        port.record()  # a local record needs an engine call that returned
    assert bindings.submitted(reservation.execution) is False
    assert port.recorded() is False
    port.send()
    with pytest.raises(RuntimeError, match="out of order"):
        port.send()
    with pytest.raises(RuntimeError, match="out of order"):
        port.recorded()
    port.record()
    assert port.stage == 2 and bindings.submitted(reservation.execution)
