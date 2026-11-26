"""The recheck-then-unlink order that Nagini verifies is the one the collector runs."""

import os
import time

import pyarrow as pa
import pytest
from workflow_ipc import retention, retirement_steps
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.publications import pin_artifact, publication_holder, release_artifact
from workflow_ipc.retention import RetentionPolicy, commit_retention, finish_retired_artifacts

from tests.durable_database import durable_db

assert durable_db


def retired(database, tmp_path):
    """A published artifact whose retirement committed and whose bytes are still on disk."""
    store = LocalArtifactStore(tmp_path / "artifacts", database)
    reference = store.write_table(pa.table({"n": [1]}))
    release_artifact(database, reference.sha256, publication_holder(reference.sha256))
    stamp = time.time() - 100
    os.utime(reference.local_path(), (stamp, stamp))
    plan = commit_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=10),
        artifact_root=store.root,
        dry_run=False,
    )
    assert plan.artifact_deletions == (f"{reference.sha256}.arrow",)
    assert reference.local_path().exists()
    return store, reference


def watch(monkeypatch):
    events: list[str] = []
    live, unlink = retention._digest_still_live, retention._unlink_all

    def recheck(*args):
        events.append("recheck")
        return live(*args)

    def remove(*args):
        events.append("unlink")
        return unlink(*args)

    monkeypatch.setattr(retention, "_digest_still_live", recheck)
    monkeypatch.setattr(retention, "_unlink_all", remove)
    return events


def state(database, digest):
    with database.transaction() as tx:
        return tx.execute(
            "SELECT state, unlinked_at FROM artifact_objects WHERE digest=?", (digest,)
        ).fetchone()


def test_a_clear_digest_is_rechecked_then_unlinked(durable_db, tmp_path, monkeypatch):
    store, reference = retired(durable_db, tmp_path)
    events = watch(monkeypatch)
    removed = finish_retired_artifacts(durable_db, store.root)
    assert removed == (f"{reference.sha256}.arrow",)
    # Both phases recheck; the second removes the bytes only after its own recheck.
    assert events[-2:] == ["recheck", "unlink"] and events.count("unlink") == 1
    assert not (store.root / f"{reference.sha256}.arrow").exists()


def test_a_live_digest_is_reverted_and_never_unlinked(durable_db, tmp_path, monkeypatch):
    store, reference = retired(durable_db, tmp_path)
    pin_artifact(durable_db, reference.sha256, "late-holder", opaque=True)
    events = watch(monkeypatch)
    assert finish_retired_artifacts(durable_db, store.root) == ()
    assert "unlink" not in events and events == ["recheck"]
    assert reference.local_path().exists()
    assert state(durable_db, reference.sha256)[0] == "published"


def test_the_recheck_is_the_only_gate_between_retirement_and_unlink(
    durable_db, tmp_path, monkeypatch
):
    store, reference = retired(durable_db, tmp_path)
    pin_artifact(durable_db, reference.sha256, "late-holder", opaque=True)
    # Forcing the recheck to say "clear" removes a pinned artifact: nothing else stops it,
    # which is why the proof is about the order and not about the predicate.
    monkeypatch.setattr(retention, "_digest_still_live", lambda *_args: False)
    assert finish_retired_artifacts(durable_db, store.root) == (f"{reference.sha256}.arrow",)


def test_the_collector_runs_finish_entry_over_the_adapter(durable_db, tmp_path, monkeypatch):
    store, _reference = retired(durable_db, tmp_path)
    seen = []
    real = retirement_steps.finish_entry
    assert vars(retention)["finish_entry"] is real

    def recording(port):
        seen.append((type(port).__name__, port.stage))
        return real(port)

    monkeypatch.setattr(retention, "finish_entry", recording)
    finish_retired_artifacts(durable_db, store.root)
    assert seen == [("_RetiredEntry", 0)]
    assert issubclass(vars(retention)["_RetiredEntry"], retirement_steps.RetiredEntryPort)


def test_the_adapter_refuses_out_of_order_steps(durable_db, tmp_path):
    store, reference = retired(durable_db, tmp_path)
    with durable_db.transaction() as tx:
        port = retention._RetiredEntry(tx, store.root, reference.sha256, "arrow", set(), 0.0, [])
        for step in (port.revert, port.unlink):
            with pytest.raises(RuntimeError, match="out of order"):
                step()
        assert port.stage == 0 and reference.local_path().exists()
        assert port.recheck_live() is False and port.stage == 2
        with pytest.raises(RuntimeError, match="out of order"):
            port.revert()  # a clear recheck cannot be reverted
        with pytest.raises(RuntimeError, match="out of order"):
            port.recheck_live()
