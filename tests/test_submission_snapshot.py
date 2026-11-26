"""A submission identifies the request frozen at construction, not a caller's dicts."""

import copy
import hashlib
import json
from dataclasses import FrozenInstanceError

import pytest
from dagster_workflow_engines.core import Bindings, Coordinator, Execution, Status, Submission
from dagster_workflow_engines.reconcile import reconcile_runs
from workflow_ipc.database import Database
from workflow_ipc.messages import ConflictError

from tests.test_core import MemoryEngine

# Bytes and identities the baseline release wrote for these requests, spelled out
# so no value below is computed by the code under test.
GOLDEN_BODY = b'{"payload":{"n":1},"queue":"dagster","workflow":"workflow"}'
GOLDEN_DIGEST = "b09ae9b6ebf43560a8077412ec0b0cd9434e6ab84a9b7a572441fcfc0b262d38"
GOLDEN_EXECUTION_ID = "dw-be24dc4a2b6b72badd8513454946ab8fc3c8647e952eb3ebca85cd5326e8a737"
# A baseline body whose numeric-looking keys were sorted as integers (2 before 10).
# A fresh encoding of the same decoded JSON sorts "10" before "2".
LEGACY_BODY = (
    '{"payload":{"2":"legacy-two","10":"legacy-ten"},"queue":"dagster","workflow":"workflow"}'
)
LEGACY_DIGEST = "8c1d315f1eb7d30524c4fd7b759cff3f48dc8ff381810df47596acd8ade74384"
LEGACY_PROJECTED_DIGEST = "e24cc8c82b139a4edec8beff560882dc0f9c1c2eb065107eb811ba19f1c6c004"


@pytest.fixture
def bindings(tmp_path):
    return Bindings(Database(f"sqlite:///{tmp_path}/bindings.db"))


def stored(bindings, key):
    with bindings.database.transaction() as tx:
        return tx.execute(
            "SELECT execution_id, digest, request, submitted FROM workflow_bindings "
            "WHERE submission_key=?",
            (key,),
        ).fetchone()


def seed_legacy(bindings, engine, key="legacy:1"):
    execution_id = "recorded-before-upgrade"
    with bindings.database.transaction() as tx:
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, ?, ?, ?, ?, 'pending', 0)""",
            (engine.identity, key, execution_id, LEGACY_DIGEST, LEGACY_BODY),
        )
    return execution_id


def test_golden_request_bytes_digest_and_execution_id(bindings):
    submission = Submission("workflow", {"n": 1})
    assert submission.canonical_request == GOLDEN_BODY
    assert submission.digest == GOLDEN_DIGEST
    assert hashlib.sha256(GOLDEN_BODY).hexdigest() == GOLDEN_DIGEST
    reservation = bindings.reserve("test:deployment", "orders:1", submission)
    assert reservation.execution.execution_id == GOLDEN_EXECUTION_ID
    assert stored(bindings, "orders:1") == (
        GOLDEN_EXECUTION_ID,
        GOLDEN_DIGEST,
        GOLDEN_BODY.decode(),
        0,
    )


def test_v1_wire_shape_has_only_workflow_payload_queue():
    submission = Submission("workflow", {"n": 1}, queue="orders")
    assert submission.to_wire() == {"workflow": "workflow", "payload": {"n": 1}, "queue": "orders"}
    assert Submission.from_wire(submission.to_wire()) == submission
    assert Submission.from_wire({"workflow": "workflow", "payload": {"n": 1}}) == Submission(
        "workflow", {"n": 1}
    )
    with pytest.raises(TypeError):
        Submission.from_wire({"workflow": "w", "payload": {}, "queue": "q", "extra": 1})
    with pytest.raises(TypeError):
        Submission.from_wire([])


def test_caller_mutation_before_reserve_cannot_change_the_request(bindings):
    source = json.loads('{"items": [1, {"deep": "a"}]}')
    inner = source["items"][1]
    submission = Submission("workflow", source)
    digest = submission.digest
    source["items"].append(2)
    inner["deep"] = "b"
    source["new"] = True
    assert submission.digest == digest
    assert submission.payload == {"items": [1, {"deep": "a"}]}
    reservation = bindings.reserve("e", "k", submission)
    assert reservation.submission.payload == {"items": [1, {"deep": "a"}]}
    assert json.loads(stored(bindings, "k")[2])["payload"] == {"items": [1, {"deep": "a"}]}


def test_exports_are_fresh_dictionaries_and_mutation_is_inert():
    submission = Submission("workflow", {"a": {"b": [1]}})
    first: dict = submission.payload
    second: dict = submission.payload
    assert first == second and first is not second and first["a"] is not second["a"]
    first["a"]["b"].append(2)
    first["x"] = 1
    assert submission.payload == {"a": {"b": [1]}}
    assert type(first) is dict


def test_caller_mutation_after_reserve_and_after_acceptance_is_not_sent(tmp_path):
    engine = MemoryEngine()
    sent = []
    original_submit = engine.submit

    def recording_submit(execution_id, submission):
        sent.append(submission.payload)
        original_submit(execution_id, submission)

    engine.submit = recording_submit
    coordinator = Coordinator(engine, Bindings(Database(f"sqlite:///{tmp_path}/b.db")))
    source: dict = {"n": [1]}
    submission = Submission("work", source)
    reservation = coordinator.bindings.reserve(engine.identity, "key", submission)
    source["n"].append(2)  # after reserve, before the send
    coordinator._deliver(reservation)
    source["n"].append(3)  # after acceptance
    assert coordinator.submit("key", Submission("work", {"n": [1]})) == reservation.execution
    assert sent == [{"n": [1]}]


def test_first_send_and_recovery_send_the_same_payload(tmp_path):
    engine = MemoryEngine()
    sent = []
    original_submit = engine.submit

    def recording_submit(execution_id, submission):
        sent.append((execution_id, submission.workflow, submission.payload, submission.queue))
        original_submit(execution_id, submission)

    engine.submit = recording_submit
    database = Database(f"sqlite:///{tmp_path}/b.db")
    coordinator = Coordinator(engine, Bindings(database))
    engine.lose_response = True
    with pytest.raises(ConnectionError):
        coordinator.submit("key", Submission("work", {"b": 1, "a": [True, None, 1.5]}, "q"))
    assert Coordinator(engine, Bindings(database)).reconcile() == {"key": Status.RUNNING}
    assert len(sent) == 2 and sent[0] == sent[1]


@pytest.mark.parametrize(
    ("payload", "error"),
    [
        ({"t": (1, 2)}, TypeError),
        ({"s": {1}}, TypeError),
        ({"b": b"x"}, TypeError),
        ({"o": object()}, TypeError),
        ({1: "numeric key"}, TypeError),
        ({"nan": float("nan")}, ValueError),
        ({"inf": [float("inf")]}, ValueError),
        ([1], TypeError),
        ("text", TypeError),
        (None, TypeError),
    ],
)
def test_nonportable_payloads_are_rejected_before_any_effect(tmp_path, payload, error):
    engine = MemoryEngine()
    database = Database(f"sqlite:///{tmp_path}/b.db")
    coordinator = Coordinator(engine, Bindings(database))
    with pytest.raises(error):
        coordinator.submit("key", Submission("work", payload))
    with database.transaction() as tx:
        assert tx.execute("SELECT count(*) FROM workflow_bindings").fetchone()[0] == 0
    assert engine.executions == {}


def test_cycles_are_rejected_and_shared_references_are_not_cycles():
    loop: dict = {}
    loop["self"] = loop
    with pytest.raises(ValueError, match="cycles"):
        Submission("work", loop)
    other: list = []
    other.append(other)
    with pytest.raises(ValueError, match="cycles"):
        Submission("work", {"a": other})
    shared = [1]
    assert Submission("work", {"a": shared, "b": shared}).payload == {"a": [1], "b": [1]}


@pytest.mark.parametrize("depth", [1, 128, 400])
def test_nesting_is_not_budgeted_beyond_what_json_itself_allows(depth):
    nested: object = [1]
    for _ in range(depth):
        nested = [nested]
    submission = Submission("work", {"deep": nested})
    assert json.loads(submission.canonical_request)["payload"]["deep"] == nested
    assert submission.payload == {"deep": nested}


def test_a_legacy_row_nested_128_deep_is_replayed_with_its_recorded_identity(tmp_path):
    body = (
        '{"payload":{"deep":' + "[" * 128 + "]" * 128 + '},"queue":"dagster","workflow":"workflow"}'
    )
    digest = hashlib.sha256(body.encode()).hexdigest()
    engine = MemoryEngine()
    sent = []
    original_submit = engine.submit

    def recording_submit(execution_id, submission):
        sent.append((execution_id, submission.payload))
        original_submit(execution_id, submission)

    engine.submit = recording_submit
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    with bindings.database.transaction() as tx:
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, 'deep:1', 'recorded-deep', ?, ?, 'pending', 0)""",
            (engine.identity, digest, body),
        )
    ordinary = Coordinator(engine, bindings)
    ordinary.submit("ordinary:1", Submission("workflow", {"n": 1}))
    bindings.reserve(engine.identity, "later:1", Submission("workflow", {"n": 2}))
    outcomes = Coordinator(engine, bindings).reconcile()
    assert set(outcomes) == {"deep:1", "later:1", "ordinary:1"}
    assert [eid for eid, _ in sent if eid == "recorded-deep"] == ["recorded-deep"]
    payload = dict(sent)["recorded-deep"]
    assert json.dumps(payload, separators=(",", ":")) == '{"deep":' + "[" * 128 + "]" * 128 + "}"
    assert stored(bindings, "deep:1")[:3] == ("recorded-deep", digest, body)
    # A fresh request of the same value has the same bytes, so it reattaches.
    fresh = Submission("workflow", payload)
    assert fresh.digest == digest
    assert bindings.reserve(engine.identity, "deep:1", fresh).execution.execution_id == (
        "recorded-deep"
    )


def test_a_legacy_submission_keeps_its_recorded_bytes_through_copy_and_pickle():
    legacy = Submission.from_persisted(LEGACY_BODY)
    assert legacy.digest == LEGACY_DIGEST
    rebuild, arguments = legacy.__reduce__()  # what pickle and copy call
    for clone in (copy.copy(legacy), copy.deepcopy(legacy), rebuild(*arguments)):
        assert clone == legacy and clone.digest == LEGACY_DIGEST
        assert clone.canonical_request == LEGACY_BODY.encode()


def test_submission_is_frozen_hashable_and_copyable():
    submission = Submission("work", {"n": [1]})
    with pytest.raises(FrozenInstanceError):
        submission.workflow = "other"
    with pytest.raises(FrozenInstanceError):
        del submission.queue
    assert hash(submission) == hash(Submission("work", {"n": [1]}))
    rebuild, arguments = submission.__reduce__()
    for clone in (copy.copy(submission), copy.deepcopy(submission), rebuild(*arguments)):
        assert clone == submission and clone.digest == submission.digest
    assert Submission("work", {"n": [1]}) != Submission("work", {"n": [2]})
    assert Submission("work", {}, "a") != Submission("work", {}, "b")
    with pytest.raises(ValueError, match="required"):
        Submission("", {})
    with pytest.raises(ValueError, match="required"):
        Submission("work", {}, "")


def test_pre_reserved_key_is_reattached_not_reminted(tmp_path):
    engine = MemoryEngine()
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    coordinator = Coordinator(engine, bindings)
    reserved = bindings.reserve(engine.identity, "orders:1", Submission("workflow", {"n": 1}))
    assert reserved.execution.execution_id == GOLDEN_EXECUTION_ID
    execution = coordinator.submit("orders:1", Submission("workflow", {"n": 1}))
    assert execution == reserved.execution and list(engine.executions) == [GOLDEN_EXECUTION_ID]
    with pytest.raises(ConflictError):
        coordinator.submit("orders:1", Submission("workflow", {"n": 2}))
    with pytest.raises(ConflictError):
        coordinator.submit("orders:1", Submission("workflow", {"n": 1}, "other-queue"))
    assert stored(bindings, "orders:1")[1] == GOLDEN_DIGEST


def test_legacy_binding_is_replayed_by_its_recorded_id_and_raw_body(tmp_path):
    engine = MemoryEngine()
    sent = []
    original_submit = engine.submit

    def recording_submit(execution_id, submission):
        sent.append((execution_id, submission))
        original_submit(execution_id, submission)

    engine.submit = recording_submit
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    recorded = seed_legacy(bindings, engine)
    [reservation] = bindings.pending(engine.identity)
    assert reservation.execution.execution_id == recorded
    assert reservation.submission.canonical_request == LEGACY_BODY.encode()
    assert reservation.submission.digest == LEGACY_DIGEST
    assert Coordinator(engine, bindings).reconcile() == {"legacy:1": Status.RUNNING}
    assert [eid for eid, _ in sent] == [recorded]
    assert sent[0][1].payload == {"2": "legacy-two", "10": "legacy-ten"}
    # Recovery never rewrites the recorded digest, body or ID.
    assert stored(bindings, "legacy:1") == (recorded, LEGACY_DIGEST, LEGACY_BODY, 1)


def test_fresh_request_for_a_legacy_key_still_conflicts(tmp_path):
    engine = MemoryEngine()
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    recorded = seed_legacy(bindings, engine)
    fresh = Submission("workflow", {"2": "legacy-two", "10": "legacy-ten"})
    assert fresh.digest == LEGACY_PROJECTED_DIGEST != LEGACY_DIGEST
    with pytest.raises(ConflictError):
        bindings.reserve(engine.identity, "legacy:1", fresh)
    assert stored(bindings, "legacy:1")[:3] == (recorded, LEGACY_DIGEST, LEGACY_BODY)


def test_run_reconciliation_does_not_rereserve_a_legacy_binding(tmp_path):
    engine = MemoryEngine()
    bindings = Bindings(Database(f"sqlite:///{tmp_path}/b.db"))
    body = LEGACY_BODY.replace('"workflow":"workflow"', '"workflow":"dagster.pushdown.v1"')
    digest = hashlib.sha256(body.encode()).hexdigest()
    key = "dagster:run:legacy"
    with bindings.database.transaction() as tx:
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, ?, 'recorded', ?, ?, 'pending', 1)""",
            (engine.identity, key, digest, body),
        )
    engine.executions["recorded"] = Status.RUNNING
    coordinator = Coordinator(engine, bindings)
    assert reconcile_runs(coordinator) == {key: Status.RUNNING}
    assert stored(bindings, key)[:3] == ("recorded", digest, body)


def test_execution_parses_each_identity_role():
    good = json.loads('{"engine": "e", "key": "k", "execution_id": "x"}')
    assert Execution(**good).key == "k"
    for field, value in (("engine", ""), ("key", 1)):
        bad = json.loads(json.dumps(good))
        bad[field] = value
        with pytest.raises(ValueError, match="required"):
            Execution(**bad)
