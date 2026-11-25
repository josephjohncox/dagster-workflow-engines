"""The retirement decision that Nagini verifies is the one the collector executes."""

import itertools
import os
import sys
import time

import pyarrow as pa
import pytest
from workflow_ipc import proof_annotations, retention, retirement_policy
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import Envelope
from workflow_ipc.publications import (
    lease_pending,
    publication_holder,
    release_artifact,
    release_pending,
)
from workflow_ipc.retention import RetentionPolicy, commit_retention
from workflow_ipc.retirement_policy import pending_retirable, published_retirable

from tests.durable_database import durable_db

assert durable_db

DIGEST = "a" * 64
PUBLISHED = f"{DIGEST}.arrow"
PENDING = ".pending-upload"


def _age(path, seconds: float) -> None:
    stamp = time.time() - seconds
    os.utime(path, (stamp, stamp))


def test_published_decision_matches_an_independent_table():
    eligible = 0
    for facts in itertools.product([False, True], repeat=7):
        managed, pinned, referenced, active, enabled, aged, blocked = facts
        expected = managed and enabled and aged and not (pinned or referenced or active or blocked)
        assert published_retirable(*facts) is expected
        eligible += expected
    assert eligible == 1  # the decision is not vacuously False


def test_pending_decision_matches_an_independent_table():
    eligible = 0
    for facts in itertools.product([False, True], repeat=5):
        active, expired, enabled, aged, blocked = facts
        expected = expired and enabled and aged and not (active or blocked)
        assert pending_retirable(*facts) is expected
        eligible += expected
    assert eligible == 1


def test_importing_the_policy_needs_no_verifier():
    assert "nagini_contracts" not in sys.modules
    assert proof_annotations.Ensures(True) is True
    assert proof_annotations.Implies(False, False) is True
    assert proof_annotations.Result() is True


def _scan(
    tmp_path, *, policy, protected=(), pinned=(), managed=(), active=(), expired=(), blocked=()
):
    for name in (PUBLISHED, PENDING):
        (tmp_path / name).write_bytes(b"x")
        _age(tmp_path / name, 100)
    return retention._classify_files(
        tmp_path,
        policy,
        set(protected),
        set(pinned),
        set(managed),
        set(active),
        set(expired),
        tuple(blocked),
        time.time(),
    )


OPEN = RetentionPolicy(orphan_artifact_min_age=10, pending_artifact_min_age=10)


def test_scanner_retires_when_every_fact_allows(tmp_path):
    deleted, pending, kept, unsafe = _scan(
        tmp_path, policy=OPEN, managed=[DIGEST], expired=[PENDING]
    )
    assert (deleted, pending, kept, unsafe) == ([PUBLISHED], [PENDING], [], [])


@pytest.mark.parametrize(
    "facts",
    [
        {"managed": []},
        {"pinned": [DIGEST]},
        {"protected": [DIGEST]},
        {"active": [PUBLISHED]},
        {"blocked": ["legacy"]},
    ],
)
def test_scanner_keeps_published_files_when_a_guard_holds(tmp_path, facts):
    allowed = {"managed": [DIGEST], "expired": [PENDING]}
    deleted, pending, _kept, _ = _scan(tmp_path, policy=OPEN, **{**allowed, **facts})
    assert deleted == []
    assert pending == ([] if "blocked" in facts else [PENDING])


@pytest.mark.parametrize(
    "facts",
    [{"expired": []}, {"active": [PENDING]}, {"blocked": ["legacy"]}],
)
def test_scanner_keeps_pending_files_when_a_guard_holds(tmp_path, facts):
    allowed = {"managed": [DIGEST], "expired": [PENDING]}
    _deleted, pending, kept, _ = _scan(tmp_path, policy=OPEN, **{**allowed, **facts})
    assert pending == []
    assert PENDING in kept


def test_scanner_needs_an_enabled_and_satisfied_horizon(tmp_path):
    facts = {"managed": [DIGEST], "expired": [PENDING]}
    for policy in (
        RetentionPolicy(),
        RetentionPolicy(orphan_artifact_min_age=1000, pending_artifact_min_age=1000),
    ):
        deleted, pending, kept, _ = _scan(tmp_path, policy=policy, **facts)
        assert deleted == [] and pending == [] and set(kept) == {PUBLISHED, PENDING}


def test_scanner_calls_the_verified_functions_with_the_observed_facts(tmp_path, monkeypatch):
    calls = []

    def published(**facts):
        calls.append(("published", facts))
        return False

    def pending(**facts):
        calls.append(("pending", facts))
        return False

    monkeypatch.setattr(retention, "published_retirable", published)
    monkeypatch.setattr(retention, "pending_retirable", pending)
    deleted, pending_names, kept, _ = _scan(
        tmp_path, policy=OPEN, managed=[DIGEST], pinned=[DIGEST], expired=[PENDING]
    )
    assert (deleted, pending_names) == ([], []) and set(kept) == {PUBLISHED, PENDING}
    assert calls == [
        (
            "pending",
            {
                "active_lease": False,
                "expired_lease": True,
                "horizon_enabled": True,
                "aged": True,
                "blocked": False,
            },
        ),
        (
            "published",
            {
                "managed": True,
                "pinned": True,
                "referenced": False,
                "active_lease": False,
                "horizon_enabled": True,
                "aged": True,
                "blocked": False,
            },
        ),
    ]


def test_scanner_follows_the_imported_decision_even_against_a_pin(tmp_path, monkeypatch):
    # With the guard function replaced, a pinned digest is retired: the scanner holds
    # no second copy of the rule, so a wrong rule in the verified file is not masked.
    monkeypatch.setattr(retention, "published_retirable", lambda **_facts: True)
    deleted, _, _, _ = _scan(tmp_path, policy=OPEN, managed=[DIGEST], pinned=[DIGEST])
    assert deleted == [PUBLISHED]


def test_the_collector_imports_the_functions_defined_in_the_verified_file():
    namespace = vars(retention)
    assert namespace["published_retirable"] is retirement_policy.published_retirable
    assert namespace["pending_retirable"] is retirement_policy.pending_retirable
    assert retirement_policy.published_retirable.__module__ == "workflow_ipc.retirement_policy"


def test_commit_retention_retires_only_an_unprotected_managed_artifact(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    free = store.write_table(pa.table({"n": [1]}))
    pinned = store.write_table(pa.table({"n": [2]}))
    referenced = store.write_table(pa.table({"n": [3]}))
    stranger = store.root / ("b" * 64 + ".arrow")
    stranger.write_bytes(b"not managed")
    for reference in (free, referenced):
        release_artifact(durable_db, reference.sha256, publication_holder(reference.sha256))
    Mailbox(durable_db, "inbox").put(
        Envelope.json("event", "key", {"digest": referenced.sha256}, message_id="ref")
    )
    for path in (free.local_path(), pinned.local_path(), referenced.local_path(), stranger):
        _age(path, 100)
    pending = store.root / ".pending-gone"
    pending.write_bytes(b"partial")
    _age(pending, 100)
    lease_pending(durable_db, pending.name, seconds=3600)
    release_pending(durable_db, pending.name)
    plan = commit_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=10, pending_artifact_min_age=10),
        artifact_root=store.root,
        dry_run=True,
    )
    assert plan.artifact_deletions == (f"{free.sha256}.arrow",)
    assert plan.pending_deletions == (pending.name,)
    assert set(plan.preserved_artifacts) == {
        f"{pinned.sha256}.arrow",
        f"{referenced.sha256}.arrow",
        stranger.name,
    }
