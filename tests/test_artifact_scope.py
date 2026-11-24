"""Parent acceptance regressions: an artifact directory needs one authority.

Rejecting an unsafe registry/mode combination before returning a reference is
acceptable. Silently returning a reference that another registry/retirement
immediately deletes is not.
"""

import pyarrow as pa
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.publications import publication_holder, release_artifact
from workflow_ipc.retention import (
    RetentionPolicy,
    apply_retention,
    commit_retention,
    finish_retired_artifacts,
)


def test_other_registry_cannot_delete_live_publication(tmp_path):
    shared = tmp_path / "artifacts"
    first = Database(f"sqlite:///{tmp_path}/first.db")
    second = Database(f"sqlite:///{tmp_path}/second.db")
    table = pa.table({"n": [1]})
    reference = LocalArtifactStore(shared, first).write_table(table)
    try:
        other = LocalArtifactStore(shared, second).write_table(table)
    except ValueError as error:
        assert "registry" in str(error).lower(), "Refusal must identify the unsafe registry scope"
        assert reference.local_path().exists()
        return
    assert other == reference
    with second.transaction() as tx:
        assert (
            tx.execute(
                "SELECT COUNT(*) FROM artifact_pins WHERE digest=?", (other.sha256,)
            ).fetchone()[0]
            == 1
        )
    release_artifact(first, reference.sha256, publication_holder(reference.sha256))
    apply_retention(
        first,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=shared,
        dry_run=False,
    )
    assert (shared / f"{other.sha256}.arrow").exists(), (
        "GC in one registry deleted a publication still pinned in another"
    )


def test_unmanaged_republish_is_not_removed_by_old_retirement(tmp_path):
    shared = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.db")
    table = pa.table({"n": [1]})
    reference = LocalArtifactStore(shared, database).write_table(table)
    release_artifact(database, reference.sha256, publication_holder(reference.sha256))
    plan = commit_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=shared,
        dry_run=False,
    )
    assert plan.artifact_deletions
    try:
        acknowledged = LocalArtifactStore(shared).write_table(table)
    except ValueError as error:
        assert any(word in str(error).lower() for word in ("registry", "managed")), (
            "Refusal must identify the unsafe mixed publication mode"
        )
        return
    assert acknowledged == reference
    assert acknowledged.local_path().exists()
    finish_retired_artifacts(database, shared)
    assert (shared / f"{acknowledged.sha256}.arrow").exists(), (
        "A committed retirement deleted a later acknowledged unmanaged publication"
    )


def test_one_registry_cannot_confuse_two_artifact_roots(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/registry.db")
    first_root, second_root = tmp_path / "first", tmp_path / "second"
    table = pa.table({"n": [1]})
    first = LocalArtifactStore(first_root, database).write_table(table)
    try:
        second = LocalArtifactStore(second_root, database).write_table(table)
    except ValueError as error:
        assert any(word in str(error).lower() for word in ("registry", "root"))
        assert first.local_path().exists()
        return
    assert first.sha256 == second.sha256 and first.uri != second.uri
    release_artifact(database, first.sha256, publication_holder(first.sha256))
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=second_root,
        dry_run=False,
    )
    assert (second_root / f"{second.sha256}.arrow").exists(), (
        "Releasing the first root's publication removed the second root's distinct owner"
    )


def test_managed_adoption_cannot_forget_existing_unmanaged_reference(tmp_path):
    shared = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.db")
    table = pa.table({"n": [1]})
    raw = LocalArtifactStore(shared).write_table(table)
    try:
        managed = LocalArtifactStore(shared, database).write_table(table)
    except ValueError as error:
        assert any(word in str(error).lower() for word in ("registry", "managed", "adopt"))
        assert raw.local_path().exists()
        return
    assert managed == raw
    release_artifact(database, managed.sha256, publication_holder(managed.sha256))
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=shared,
        dry_run=False,
    )
    assert (shared / f"{raw.sha256}.arrow").exists(), (
        "Implicit managed adoption deleted a reference returned earlier to an unmanaged caller"
    )
