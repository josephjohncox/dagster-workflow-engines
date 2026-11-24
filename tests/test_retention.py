"""Retention keeps tombstones and live artifact references, including on PostgreSQL."""

import hashlib
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest
from datafusion_workflows.runner import DataFusionRunner, Query
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import ConflictError, Envelope, canonical_json, encode
from workflow_ipc.publications import (
    lease_pending,
    pin_artifact,
    publication_holder,
    release_artifact,
    release_pending,
)
from workflow_ipc.retention import (
    RetentionExpired,
    RetentionPolicy,
    apply_retention,
    commit_retention,
    finish_retired_artifacts,
)

from tests.durable_database import durable_db

assert durable_db


def _sqlite(tmp_path) -> Database:
    return Database(f"sqlite:///{tmp_path / 'retention.sqlite'}")


def _age(path, seconds: float) -> None:
    stamp = time.time() - seconds
    os.utime(path, (stamp, stamp))


def test_redaction_keeps_deduplication_tombstone(durable_db):
    mailbox = Mailbox(durable_db, "inbox")
    message = Envelope.json("event", "key", {"n": 1}, message_id="retained")
    assert mailbox.put(message)
    delivery = mailbox.claim()
    assert delivery is not None
    mailbox.ack(delivery)
    policy = RetentionPolicy(redact_done_message_bodies_after=0)
    preview = apply_retention(durable_db, policy)
    assert preview.dry_run is True
    assert preview.redacted_messages == (("inbox", "retained"),)
    assert mailbox.put(message) is False
    with durable_db.transaction() as tx:
        body = tx.execute(
            "SELECT body FROM workflow_messages WHERE message_id=?",
            ("retained",),
        ).fetchone()[0]
    assert bytes(body) == encode(message)
    applied = apply_retention(durable_db, policy, dry_run=False)
    assert applied.redacted_messages == (("inbox", "retained"),)
    assert mailbox.put(message) is False
    assert mailbox.claim() is None
    with durable_db.transaction() as tx:
        row = tx.execute(
            "SELECT digest, body, done FROM workflow_messages WHERE message_id=?",
            ("retained",),
        ).fetchone()
    assert row[1] in {b"", memoryview(b"")} or bytes(row[1]) == b""
    assert row[2] == 1
    assert row[0] == hashlib.sha256(encode(message)).hexdigest()


def test_redaction_horizon_starts_at_acknowledgement(durable_db):
    mailbox = Mailbox(durable_db, "inbox")
    message = Envelope.json("event", "old", {"secret": "keep"}, message_id="old")
    assert mailbox.put(message)
    with durable_db.transaction() as tx:
        tx.execute(
            "UPDATE workflow_messages SET available_at=? WHERE message_id=?",
            (time.time() - 86_400, "old"),
        )
    delivery = mailbox.claim()
    assert delivery is not None
    mailbox.ack(delivery)
    with durable_db.transaction() as tx:
        available = tx.execute(
            "SELECT available_at FROM workflow_messages WHERE message_id=?",
            ("old",),
        ).fetchone()[0]
    assert time.time() - float(available) < 30
    applied = apply_retention(
        durable_db,
        RetentionPolicy(redact_done_message_bodies_after=3600),
        dry_run=False,
    )
    assert applied.redacted_messages == ()
    with durable_db.transaction() as tx:
        body = tx.execute(
            "SELECT body FROM workflow_messages WHERE message_id=?",
            ("old",),
        ).fetchone()[0]
    assert bytes(body) == encode(message)


def test_pending_and_leased_messages_are_not_redacted(durable_db):
    mailbox = Mailbox(durable_db, "inbox")
    pending = Envelope.json("event", "pending", {}, message_id="pending")
    leased = Envelope.json("event", "leased", {}, message_id="leased")
    mailbox.put(leased)
    mailbox.put(pending)
    delivery = mailbox.claim()
    assert delivery is not None and delivery.message.message_id == "leased"
    plan = apply_retention(
        durable_db,
        RetentionPolicy(redact_done_message_bodies_after=0),
        dry_run=False,
    )
    assert plan.redacted_messages == ()
    second = mailbox.claim()
    assert second is not None and second.message == pending


def test_expired_checkpoint_does_not_rerun(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts")
    runner = DataFusionRunner(durable_db, store)
    query = Query.sql("select cast(7 as bigint) as answer")
    original = runner.run("stage", query)
    with durable_db.transaction() as tx:
        tx.execute(
            "UPDATE datafusion_checkpoints SET completed_at=? WHERE submission_key=?",
            (time.time() - 3600, "stage"),
        )
    preview = apply_retention(
        durable_db,
        RetentionPolicy(expire_checkpoint_results_after=10),
    )
    assert preview.expired_checkpoints == ("stage",)
    assert runner.run("stage", query) == original
    apply_retention(
        durable_db,
        RetentionPolicy(expire_checkpoint_results_after=10),
        dry_run=False,
    )
    with pytest.raises(RetentionExpired):
        runner.run("stage", query)
    with pytest.raises(ConflictError):
        runner.run("stage", Query.sql("select cast(8 as bigint) as answer"))
    with durable_db.transaction() as tx:
        row = tx.execute(
            "SELECT digest, result FROM datafusion_checkpoints WHERE submission_key=?",
            ("stage",),
        ).fetchone()
    assert row[0]
    assert '"retention":"expired"' in row[1]
    assert original.local_path().exists()


def test_artifact_gc_preserves_references_symlinks_and_pending_work(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    runner = DataFusionRunner(durable_db, store)
    kept = runner.run("kept", Query.sql("select cast(1 as bigint) as n"))
    orphan = store.write_table(pa.table({"orphan": [1]}))
    release_artifact(durable_db, orphan.sha256, publication_holder(orphan.sha256))
    mentioned = store.write_table(pa.table({"mentioned": [1]}))
    release_artifact(durable_db, mentioned.sha256, publication_holder(mentioned.sha256))
    unknown = store.root / f"{'e' * 64}.arrow"
    unknown.write_bytes(b"legacy-unregistered")
    _age(kept.local_path(), 100)
    _age(orphan.local_path(), 100)
    _age(mentioned.local_path(), 100)
    _age(unknown, 100)
    mailbox = Mailbox(durable_db, "inbox")
    mailbox.put(
        Envelope.json(
            "event",
            "key",
            {"artifact": mentioned.sha256},
            message_id="live-reference",
        )
    )
    pending = tmp_path / "artifacts" / ".pending-live"
    pending.write_bytes(b"still-publishing")
    lease_pending(durable_db, pending.name, seconds=3600)
    released_pending = tmp_path / "artifacts" / ".pending-released"
    released_pending.write_bytes(b"finished")
    lease_pending(durable_db, released_pending.name, seconds=3600)
    release_pending(durable_db, released_pending.name)
    _age(released_pending, 100)
    unknown_pending = tmp_path / "artifacts" / ".pending-unknown"
    unknown_pending.write_bytes(b"not-leased")
    _age(unknown_pending, 100)
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"do-not-delete")
    link_name = "ab" * 32 + ".arrow"
    link = store.root / link_name
    link.symlink_to(outside)
    nested = store.root / "nested"
    nested.mkdir()
    policy = RetentionPolicy(orphan_artifact_min_age=0, pending_artifact_min_age=50)
    dry = apply_retention(durable_db, policy, artifact_root=store.root)
    assert orphan.local_path().name in dry.artifact_deletions
    assert kept.local_path().name in dry.preserved_artifacts
    assert mentioned.local_path().name in dry.preserved_artifacts
    assert unknown.name in dry.preserved_artifacts
    assert released_pending.name in dry.pending_deletions
    assert pending.name in dry.preserved_artifacts
    assert unknown_pending.name in dry.preserved_artifacts
    assert link_name in dry.skipped_unsafe
    assert "nested" in dry.skipped_unsafe
    assert orphan.local_path().exists()
    apply_retention(durable_db, policy, artifact_root=store.root, dry_run=False)
    assert kept.local_path().exists()
    assert (store.root / f"{mentioned.sha256}.arrow").exists()
    assert unknown.exists()
    assert not (store.root / f"{orphan.sha256}.arrow").exists()
    assert pending.exists()
    assert unknown_pending.exists()
    assert not released_pending.exists()
    assert link.is_symlink()
    assert outside.exists()
    assert nested.exists()
    with durable_db.transaction() as tx:
        tx.execute(
            """CREATE TABLE dbos_workflow_status (
                workflow_id TEXT PRIMARY KEY, state TEXT NOT NULL
            )"""
        )
        tx.execute(
            "INSERT INTO dbos_workflow_status VALUES (?, ?)",
            ("engine-history", "kept"),
        )
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0, redact_done_message_bodies_after=0),
        artifact_root=store.root,
        dry_run=False,
    )
    with durable_db.transaction() as tx:
        assert tx.execute("SELECT state FROM dbos_workflow_status").fetchone()[0] == "kept"


def test_legacy_incomplete_checkpoint_blocks_artifact_deletion(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    DataFusionRunner(durable_db, store)
    with durable_db.transaction() as tx:
        tx.execute(
            """INSERT INTO datafusion_checkpoints (submission_key, digest, inputs)
            VALUES (?, ?, NULL)""",
            ("legacy-open", "a" * 64),
        )
    orphan = store.write_table(pa.table({"x": [1]}))
    release_artifact(durable_db, orphan.sha256, publication_holder(orphan.sha256))
    _age(orphan.local_path(), 100)
    plan = apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0, pending_artifact_min_age=0),
        artifact_root=store.root,
        dry_run=False,
    )
    assert plan.blocked
    assert orphan.local_path().exists()
    assert plan.artifact_deletions == ()


def test_gc_lock_keeps_checkpoint_files_visible(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts")
    runner = DataFusionRunner(durable_db, store)
    stop = False
    seen: list[str] = []

    def publish(worker: int) -> None:
        index = 0
        while not stop:
            key = f"{worker}-{index}"
            ref = runner.run(key, Query.sql("select cast(1 as bigint) as n"))
            ref.local_path()
            seen.append(key)
            index += 1

    def collect() -> None:
        while not stop:
            apply_retention(
                durable_db,
                RetentionPolicy(orphan_artifact_min_age=0),
                artifact_root=store.root,
                dry_run=False,
            )

    with ThreadPoolExecutor(max_workers=3) as pool:
        workers = [pool.submit(publish, item) for item in (1, 2)]
        collector = pool.submit(collect)
        time.sleep(1.5)
        stop = True
        collector.result(timeout=30)
        for worker in workers:
            worker.result(timeout=30)
    assert seen
    reopened = DataFusionRunner(durable_db, store)
    for key in seen:
        assert reopened.run(key, Query.sql("select cast(1 as bigint) as n")).local_path().exists()


def test_recorded_inputs_do_not_block_unrelated_orphans(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    runner = DataFusionRunner(durable_db, store)
    needed = store.write_table(pa.table({"n": [1]}))
    orphan = store.write_table(pa.table({"n": [2]}))
    release_artifact(durable_db, needed.sha256, publication_holder(needed.sha256))
    release_artifact(durable_db, orphan.sha256, publication_holder(orphan.sha256))
    _age(needed.local_path(), 100)
    _age(orphan.local_path(), 100)
    with durable_db.transaction() as tx:
        tx.execute(
            """INSERT INTO datafusion_checkpoints (submission_key, digest, inputs)
            VALUES (?, ?, ?)""",
            ("open-stage", "b" * 64, canonical_json({"source": needed.to_dict()}).decode()),
        )
    plan = apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=store.root,
        dry_run=False,
    )
    assert plan.blocked == ()
    assert (store.root / f"{needed.sha256}.arrow").exists()
    assert not (store.root / f"{orphan.sha256}.arrow").exists()
    assert (
        runner.run(
            "finished",
            Query.sql("select cast(3 as bigint) as n"),
        )
        .local_path()
        .exists()
    )


def test_commit_failure_keeps_the_live_reference(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    runner = DataFusionRunner(durable_db, store)
    original = runner.run("stage", Query.sql("select cast(7 as bigint) as answer"))
    with durable_db.transaction() as tx:
        tx.execute(
            "UPDATE datafusion_checkpoints SET completed_at=? WHERE submission_key=?",
            (time.time() - 3600, "stage"),
        )

    def fail_commit() -> None:
        raise RuntimeError("injected commit failure")

    with pytest.raises(RuntimeError, match="injected commit failure"):
        apply_retention(
            durable_db,
            RetentionPolicy(expire_checkpoint_results_after=10, orphan_artifact_min_age=0),
            artifact_root=store.root,
            dry_run=False,
            before_commit=fail_commit,
        )
    assert original.local_path().exists()
    with durable_db.transaction() as tx:
        result = tx.execute(
            """SELECT checkpoints.result, objects.state
            FROM datafusion_checkpoints AS checkpoints, artifact_objects AS objects
            WHERE checkpoints.submission_key=? AND objects.digest=?""",
            ("stage", original.sha256),
        ).fetchone()
    assert result is not None
    assert "sha256" in str(result[0])
    assert "expired" not in str(result[0])
    assert runner.run("stage", Query.sql("select cast(7 as bigint) as answer")) == original


def test_process_kill_after_retirement_is_finished_on_restart(durable_db, tmp_path):
    import os
    import subprocess
    import sys

    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    reference = store.write_table(pa.table({"n": [1]}))
    release_artifact(durable_db, reference.sha256, publication_holder(reference.sha256))
    _age(reference.local_path(), 30)
    env = os.environ.copy()
    env["ARTIFACT_DB_URL"] = durable_db.url
    env["ARTIFACT_ROOT"] = str(store.root)
    script = """
import os
from pathlib import Path
from workflow_ipc.database import Database
from workflow_ipc.retention import RetentionPolicy, commit_retention

commit_retention(
    Database(os.environ["ARTIFACT_DB_URL"]),
    RetentionPolicy(orphan_artifact_min_age=0),
    artifact_root=Path(os.environ["ARTIFACT_ROOT"]),
    dry_run=False,
)
os._exit(86)
"""
    completed = subprocess.run([sys.executable, "-c", script], env=env, check=False)
    assert completed.returncode == 86
    assert (store.root / f"{reference.sha256}.arrow").exists()
    with durable_db.transaction() as tx:
        state = tx.execute(
            "SELECT state, unlinked_at FROM artifact_objects WHERE digest=?",
            (reference.sha256,),
        ).fetchone()
    assert state[0] == "retired"
    assert state[1] is None
    finish_retired_artifacts(durable_db, store.root)
    assert not (store.root / f"{reference.sha256}.arrow").exists()
    with durable_db.transaction() as tx:
        unlinked = tx.execute(
            "SELECT unlinked_at FROM artifact_objects WHERE digest=?",
            (reference.sha256,),
        ).fetchone()[0]
    assert unlinked is not None


def test_pin_refuses_a_digest_whose_bytes_were_unlinked(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    reference = store.write_table(pa.table({"n": [1]}))
    release_artifact(durable_db, reference.sha256, publication_holder(reference.sha256))
    _age(reference.local_path(), 30)
    commit_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=store.root,
        dry_run=False,
    )
    finish_retired_artifacts(durable_db, store.root)
    path = store.root / f"{reference.sha256}.arrow"
    assert not path.exists()
    with pytest.raises(ValueError, match="already unlinked"):
        pin_artifact(durable_db, reference.sha256, "temporal:late", opaque=True)
    with durable_db.transaction() as tx:
        row = tx.execute(
            "SELECT state, unlinked_at FROM artifact_objects WHERE digest=?",
            (reference.sha256,),
        ).fetchone()
    assert row[0] == "retired"
    assert row[1] is not None
    assert not path.exists()


def test_republish_clears_committed_retirement(durable_db, tmp_path):
    store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    reference = store.write_table(pa.table({"n": [4]}))
    release_artifact(durable_db, reference.sha256, publication_holder(reference.sha256))
    _age(reference.local_path(), 30)
    commit_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=store.root,
        dry_run=False,
    )
    assert (store.root / f"{reference.sha256}.arrow").exists()
    again = store.write_table(pa.table({"n": [4]}))
    assert again.sha256 == reference.sha256
    finish_retired_artifacts(durable_db, store.root)
    assert again.local_path().exists()


def test_opaque_pin_survives_other_database_reference(durable_db, tmp_path):
    registry_store = LocalArtifactStore(tmp_path / "artifacts", durable_db)
    other = Database(f"sqlite:///{tmp_path / 'other.sqlite'}")
    released = registry_store.write_table(pa.table({"n": [1]}))
    held = registry_store.write_table(pa.table({"n": [2]}))
    release_artifact(durable_db, released.sha256, publication_holder(released.sha256))
    release_artifact(durable_db, held.sha256, publication_holder(held.sha256))
    pin_artifact(durable_db, held.sha256, "temporal:opaque-run", opaque=True)
    Mailbox(other, "history").put(
        Envelope.json("event", "other", {"artifact": released.sha256}, message_id="remote")
    )
    _age(released.local_path(), 30)
    _age(held.local_path(), 30)
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=registry_store.root,
        dry_run=False,
    )
    assert not (registry_store.root / f"{released.sha256}.arrow").exists()
    assert held.local_path().exists()
    with other.transaction() as tx:
        assert tx.execute("SELECT COUNT(*) FROM workflow_messages").fetchone()[0] == 1
