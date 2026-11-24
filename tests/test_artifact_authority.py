"""Root authority, mixed writers, unlink acknowledgement, and history pins."""

import hashlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from datafusion_workflows.runner import DataFusionRunner, Query
from workflow_ipc.artifacts import LocalArtifactStore, StagedArtifact
from workflow_ipc.authority import FENCE_NAME, bind_root, read_fence
from workflow_ipc.database import Database
from workflow_ipc.faults import clear_fault_hooks, install_fault_hook
from workflow_ipc.migrations import installed_version
from workflow_ipc.publications import (
    ensure_artifact_registry,
    history_holder,
    legacy_holder,
    pin_artifact,
    publication_holder,
    release_artifact,
)
from workflow_ipc.retention import (
    RetentionPolicy,
    apply_retention,
    commit_retention,
    finish_retired_artifacts,
)

from tests.durable_database import _drop_schema, durable_db, open_postgres

assert durable_db


def _fence_bytes(root: Path) -> bytes | None:
    path = root / FENCE_NAME
    if not path.exists():
        return None
    return path.read_bytes()


def test_registry_identity_is_not_a_url_hash(tmp_path):
    path = tmp_path / "registry.sqlite"
    spelled = Database(f"sqlite:///{path}")
    aliased = Database(f"sqlite:///{path.parent}/./{path.name}")
    assert spelled.url != aliased.url
    root = tmp_path / "artifacts"
    LocalArtifactStore(root, spelled)
    again = LocalArtifactStore(root, aliased)
    with spelled.transaction() as tx:
        identity = tx.execute("SELECT registry_id FROM artifact_authority").fetchone()[0]
    with aliased.transaction() as tx:
        assert tx.execute("SELECT registry_id FROM artifact_authority").fetchone()[0] == identity
    assert identity != hashlib.sha256(spelled.url.encode()).hexdigest()
    assert identity != hashlib.sha256(aliased.url.encode()).hexdigest()
    table = pa.table({"n": [1]})
    assert again.write_table(table).local_path().exists()


def test_constructor_race_allows_one_registry(tmp_path):
    root = tmp_path / "artifacts"
    root.mkdir()
    databases = [Database(f"sqlite:///{tmp_path}/reg-{index}.sqlite") for index in (1, 2)]
    errors: list[str] = []
    wins: list[int] = []
    barrier = threading.Barrier(2)

    def attempt(index: int) -> None:
        barrier.wait()
        try:
            LocalArtifactStore(root, databases[index])
        except ValueError as exc:
            errors.append(str(exc))
        else:
            wins.append(index)

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(attempt, (0, 1)))
    assert wins == [wins[0]]
    assert len(errors) == 1
    assert "registry" in errors[0].lower()
    assert (root / FENCE_NAME).is_file()


def test_stage_and_publish_refuse_a_foreign_writer(tmp_path):
    root = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    managed = LocalArtifactStore(root, database)
    table = pa.table({"n": [1]})
    staged = managed.stage_batches(table.schema, table.to_batches())
    published = managed.publish(staged)
    assert published.local_path().is_file()
    unmanaged = LocalArtifactStore(root)
    with pytest.raises(ValueError, match="registry"):
        unmanaged.stage_batches(table.schema, table.to_batches())
    pending = root / ".pending-foreign"
    pending.write_bytes(b"not-published")
    foreign = StagedArtifact(pending, "ab" * 32)
    with pytest.raises(ValueError, match="registry"):
        unmanaged.publish(foreign)
    assert pending.is_file()
    assert not (root / f"{'ab' * 32}.arrow").exists()
    assert published.local_path().is_file()


def test_same_digest_republish_clears_retirement(tmp_path):
    root = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    store = LocalArtifactStore(root, database)
    table = pa.table({"n": [4]})
    original = store.write_table(table)
    release_artifact(database, original.sha256, publication_holder(original.sha256))
    commit_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    again = store.write_table(table)
    assert again == original
    finish_retired_artifacts(database, root)
    assert again.local_path().is_file()


def test_pin_after_physical_unlink_before_acknowledgement_does_not_adopt(tmp_path):
    root = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    store = LocalArtifactStore(root, database)
    table = pa.table({"n": [1]})
    reference = store.write_table(table)
    release_artifact(database, reference.sha256, publication_holder(reference.sha256))
    commit_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    reference.local_path().unlink()
    with pytest.raises(ValueError, match="already unlinked"):
        pin_artifact(database, reference.sha256, "temporal:late", opaque=True)
    with database.transaction() as tx:
        state, unlinked, pins = tx.execute(
            """SELECT objects.state, objects.unlinked_at, COUNT(pins.holder)
            FROM artifact_objects AS objects
            LEFT JOIN artifact_pins AS pins ON pins.digest=objects.digest
            WHERE objects.digest=?
            GROUP BY objects.state, objects.unlinked_at""",
            (reference.sha256,),
        ).fetchone()
    assert state == "retired"
    assert unlinked is None
    assert pins == 0
    restored = store.write_table(table)
    assert restored.sha256 == reference.sha256
    finish_retired_artifacts(database, root)
    assert restored.local_path().is_file()


def test_pin_after_unlink_acknowledgement_is_refused_while_bytes_remain(tmp_path):
    root = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    store = LocalArtifactStore(root, database)
    reference = store.write_table(pa.table({"n": [1]}))
    release_artifact(database, reference.sha256, publication_holder(reference.sha256))
    commit_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    path = reference.local_path()

    def hook(_name: str) -> None:
        with pytest.raises(ValueError, match="already unlinked"):
            pin_artifact(database, reference.sha256, "temporal:during", opaque=True)
        assert path.is_file()

    install_fault_hook("after_unlinked_ack_before_unlink", hook)
    try:
        finish_retired_artifacts(database, root)
    finally:
        clear_fault_hooks()
    assert not path.exists()


def test_legacy_file_is_not_collected_when_a_registry_is_introduced(tmp_path):
    root = tmp_path / "artifacts"
    root.mkdir()
    digest = "cd" * 32
    legacy = root / f"{digest}.arrow"
    legacy.write_bytes(b"legacy-bytes")
    stamp = time.time() - 100
    os.utime(legacy, (stamp, stamp))
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    LocalArtifactStore(root, database)
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert legacy.read_bytes() == b"legacy-bytes"
    with database.transaction() as tx:
        assert (
            tx.execute(
                "SELECT COUNT(*) FROM artifact_objects WHERE digest=?",
                (digest,),
            ).fetchone()[0]
            == 0
        )


def test_upgrade_from_registry_v1_preserves_pins_and_assigns_an_opaque_id(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    with database.transaction() as tx:
        tx.execute("""CREATE TABLE artifact_objects (
            digest TEXT PRIMARY KEY, format TEXT NOT NULL, state TEXT NOT NULL,
            retired_at DOUBLE PRECISION, unlinked_at DOUBLE PRECISION
        )""")
        tx.execute("""CREATE TABLE artifact_pins (
            digest TEXT NOT NULL, holder TEXT NOT NULL, opaque INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (digest, holder)
        )""")
        tx.execute("""CREATE TABLE artifact_leases (
            name TEXT PRIMARY KEY, token TEXT NOT NULL, lease_until DOUBLE PRECISION,
            released INTEGER NOT NULL DEFAULT 0, retired INTEGER NOT NULL DEFAULT 0
        )""")
        tx.execute("""CREATE TABLE schema_migrations (
            namespace TEXT PRIMARY KEY, version INTEGER NOT NULL CHECK (version >= 1)
        )""")
        tx.execute(
            "INSERT INTO schema_migrations (namespace, version) VALUES (?, ?)",
            ("workflow_ipc.artifacts", 1),
        )
        tx.execute(
            "INSERT INTO artifact_pins (digest, holder, opaque) VALUES (?, ?, 1)",
            ("ab" * 32, "temporal:kept"),
        )
    assert ensure_artifact_registry(database) == 2
    assert installed_version(database, "workflow_ipc.artifacts") == 2
    with database.transaction() as tx:
        identity = tx.execute("SELECT registry_id, root_path FROM artifact_authority").fetchone()
        pin = tx.execute("SELECT holder FROM artifact_pins").fetchone()[0]
    assert identity[1] is None
    uuid4_text = str(identity[0])
    assert uuid4_text.count("-") == 4
    assert uuid4_text != hashlib.sha256(database.url.encode()).hexdigest()
    assert pin == "temporal:kept"


def test_dry_run_does_not_adopt_an_unbound_or_foreign_root(tmp_path):
    root = tmp_path / "artifacts"
    root.mkdir()
    payload = b"keep-these-bytes"
    artifact = root / f"{'ef' * 32}.arrow"
    artifact.write_bytes(payload)
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    ensure_artifact_registry(database)
    policy = RetentionPolicy(orphan_artifact_min_age=0)
    apply_retention(database, policy, artifact_root=root, dry_run=True)
    assert _fence_bytes(root) is None
    assert artifact.read_bytes() == payload
    foreign = str(uuid4())
    (root / FENCE_NAME).write_text('{"registry_id":"' + foreign + '"}\n')
    before = _fence_bytes(root)
    with pytest.raises(ValueError, match="registry"):
        apply_retention(database, policy, artifact_root=root, dry_run=True)
    assert _fence_bytes(root) == before
    assert artifact.read_bytes() == payload
    with pytest.raises(ValueError, match="registry"):
        apply_retention(database, policy, artifact_root=root, dry_run=False)
    assert _fence_bytes(root) == before
    assert artifact.read_bytes() == payload
    assert read_fence(root) == foreign


def test_symlink_root_and_fence_are_rejected(tmp_path):
    real = tmp_path / "artifacts"
    real.mkdir()
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    LocalArtifactStore(real, database)
    link = tmp_path / "linked"
    link.symlink_to(real, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        LocalArtifactStore(link, database)
    fence = real / FENCE_NAME
    fence.unlink()
    fence.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(ValueError, match="fence"):
        apply_retention(
            database,
            RetentionPolicy(orphan_artifact_min_age=0),
            artifact_root=real,
            dry_run=True,
        )


def test_checkpoint_update_before_commit_blocks_collection(durable_db, tmp_path):
    root = tmp_path / "artifacts"
    store = LocalArtifactStore(root, durable_db)
    runner = DataFusionRunner(durable_db, store)
    holder: list[threading.Thread] = []

    def hook(_name: str) -> None:
        def collect() -> None:
            apply_retention(
                durable_db,
                RetentionPolicy(orphan_artifact_min_age=0),
                artifact_root=root,
                dry_run=False,
            )

        thread = threading.Thread(target=collect)
        thread.start()
        holder.append(thread)
        time.sleep(0.4)
        assert thread.is_alive()

    install_fault_hook("after_artifact_before_checkpoint_commit", hook)
    try:
        reference = runner.run("stage", Query.sql("select cast(7 as bigint) as answer"))
    finally:
        clear_fault_hooks()
    assert len(holder) == 1
    holder[0].join(timeout=30)
    assert not holder[0].is_alive()
    assert reference.local_path().is_file()
    with durable_db.transaction() as tx:
        result = tx.execute(
            "SELECT result FROM datafusion_checkpoints WHERE submission_key=?",
            ("stage",),
        ).fetchone()[0]
    assert reference.sha256 in result


def test_history_pin_is_atomic_with_publication_and_outlives_expiration(durable_db, tmp_path):
    root = tmp_path / "artifacts"
    store = LocalArtifactStore(root, durable_db)
    runner = DataFusionRunner(durable_db, store)
    query = Query.sql("select cast(7 as bigint) as answer")

    def boom(_name: str) -> None:
        raise RuntimeError("boom")

    install_fault_hook("after_artifact_before_checkpoint_commit", boom)
    try:
        with pytest.raises(RuntimeError, match="boom"):
            runner.run("stage", query, retain_history=True)
    finally:
        clear_fault_hooks()
    with durable_db.transaction() as tx:
        result = tx.execute(
            "SELECT result FROM datafusion_checkpoints WHERE submission_key=?",
            ("stage",),
        ).fetchone()[0]
        pins = tx.execute(
            "SELECT COUNT(*) FROM artifact_pins WHERE holder=?",
            (history_holder("stage"),),
        ).fetchone()[0]
    assert result is None
    assert pins == 0

    reference = runner.run("stage", query, retain_history=True)
    cached = runner.run("stage", query, retain_history=True)
    assert cached == reference
    with durable_db.transaction() as tx:
        tx.execute(
            "UPDATE datafusion_checkpoints SET completed_at=? WHERE submission_key=?",
            (time.time() - 3600, "stage"),
        )
    apply_retention(
        durable_db,
        RetentionPolicy(expire_checkpoint_results_after=10, orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert reference.local_path().is_file()
    release_artifact(durable_db, reference.sha256, history_holder("stage"))
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert not (root / f"{reference.sha256}.arrow").exists()


def test_two_engine_histories_release_independently(durable_db, tmp_path):
    root = tmp_path / "artifacts"
    store = LocalArtifactStore(root, durable_db)
    runner = DataFusionRunner(durable_db, store)
    query = Query.sql("select cast(7 as bigint) as answer")
    reference = runner.run("stage", query, retain_history=True, history_scope="temporal")
    again = runner.run("stage", query, retain_history=True, history_scope="dbos")
    assert again == reference
    release_artifact(durable_db, reference.sha256, history_holder("stage", "temporal"))
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert reference.local_path().is_file()
    release_artifact(durable_db, reference.sha256, history_holder("stage", "dbos"))
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    # The checkpoint pin is a different holder. History release does not drop it.
    assert reference.local_path().is_file()
    with durable_db.transaction() as tx:
        tx.execute(
            "UPDATE datafusion_checkpoints SET completed_at=? WHERE submission_key=?",
            (time.time() - 3600, "stage"),
        )
    apply_retention(
        durable_db,
        RetentionPolicy(expire_checkpoint_results_after=10, orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert not (root / f"{reference.sha256}.arrow").exists()


def test_pin_of_unmanaged_bytes_keeps_a_legacy_holder(tmp_path):
    root = tmp_path / "artifacts"
    raw = LocalArtifactStore(root).write_table(pa.table({"n": [1]}))
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    bind_root(database, root)
    pin_artifact(database, raw.sha256, "caller", opaque=True)
    release_artifact(database, raw.sha256, "caller")
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert raw.local_path().is_file()
    release_artifact(database, raw.sha256, legacy_holder(raw.sha256))
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert not (root / f"{raw.sha256}.arrow").exists()


def test_pin_without_a_root_does_not_invent_a_published_row(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    with pytest.raises(ValueError, match="no artifact root"):
        pin_artifact(database, "a" * 64, "caller", opaque=True)
    with database.transaction() as tx:
        row = tx.execute("SELECT COUNT(*) FROM artifact_objects").fetchone()
    assert row is not None and int(row[0]) == 0


def test_baseline_checkpoint_history_pin_keeps_the_existing_file(durable_db, tmp_path):
    root = tmp_path / "artifacts"
    reference = LocalArtifactStore(root).write_table(pa.table({"answer": [7]}))
    store = LocalArtifactStore(root, durable_db)
    runner = DataFusionRunner(durable_db, store)
    query = Query.sql("select cast(7 as bigint) as answer")
    from dataclasses import asdict

    from workflow_ipc.messages import canonical_json, fingerprint

    digest = fingerprint({"query": asdict(query), "inputs": {}})
    with durable_db.transaction() as tx:
        tx.execute(
            """INSERT INTO datafusion_checkpoints
            (submission_key, digest, result, inputs, completed_at)
            VALUES (?, ?, ?, ?, ?)""",
            (
                "baseline-stage",
                digest,
                canonical_json(reference.to_dict()).decode(),
                "{}",
                time.time(),
            ),
        )
    cached = runner.run("baseline-stage", query, retain_history=True, history_scope="temporal")
    assert cached.sha256 == reference.sha256
    release_artifact(durable_db, reference.sha256, history_holder("baseline-stage", "temporal"))
    apply_retention(
        durable_db,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert reference.local_path().is_file()


def test_legacy_pin_is_what_keeps_an_adopted_file(tmp_path):
    root = tmp_path / "artifacts"
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    table = pa.table({"n": [1]})
    raw = LocalArtifactStore(root).write_table(table)
    managed = LocalArtifactStore(root, database).write_table(table)
    assert managed == raw
    with database.transaction() as tx:
        opaque = tx.execute(
            "SELECT opaque FROM artifact_pins WHERE digest=? AND holder=?",
            (raw.sha256, legacy_holder(raw.sha256)),
        ).fetchone()
    assert opaque is not None and int(opaque[0]) == 1
    release_artifact(database, managed.sha256, publication_holder(managed.sha256))
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert raw.local_path().is_file()
    release_artifact(database, raw.sha256, legacy_holder(raw.sha256))
    apply_retention(
        database,
        RetentionPolicy(orphan_artifact_min_age=0),
        artifact_root=root,
        dry_run=False,
    )
    assert not (root / f"{raw.sha256}.arrow").exists()


def _scheme_alias(url: str) -> str | None:
    if url.startswith("postgresql://"):
        return "postgres://" + url.removeprefix("postgresql://")
    if url.startswith("postgres://"):
        return "postgresql://" + url.removeprefix("postgres://")
    return None


@pytest.mark.integration
@pytest.mark.postgres
def test_postgres_registry_identity_ignores_scheme_alias(tmp_path):
    if not os.environ.get("POSTGRES_TEST_DATABASE_URL"):
        pytest.skip("Set POSTGRES_TEST_DATABASE_URL to a disposable PostgreSQL database")
    database, url, schema = open_postgres()
    try:
        alias_url = _scheme_alias(database.url)
        if not isinstance(alias_url, str):
            pytest.skip("PostgreSQL URL scheme is not an alias pair")
        alias = Database(alias_url)
        with database.transaction() as tx:
            original_schema = tx.execute("SELECT current_schema()").fetchone()[0]
        try:
            with alias.transaction() as tx:
                alias_schema = tx.execute("SELECT current_schema()").fetchone()[0]
        except Exception as exc:
            pytest.skip(f"PostgreSQL scheme alias is not connectable: {type(exc).__name__}")
        if alias_schema != original_schema:
            pytest.skip("PostgreSQL scheme alias did not keep the test schema")
        root = tmp_path / "artifacts"
        LocalArtifactStore(root, database)
        LocalArtifactStore(root, alias)
        with database.transaction() as tx:
            first = tx.execute("SELECT registry_id FROM artifact_authority").fetchone()[0]
        with alias.transaction() as tx:
            second = tx.execute("SELECT registry_id FROM artifact_authority").fetchone()[0]
        assert isinstance(first, str)
        assert first == second
        assert first != hashlib.sha256(url.encode()).hexdigest()
        assert first != hashlib.sha256(alias_url.encode()).hexdigest()
    finally:
        _drop_schema(url, schema)


@pytest.mark.integration
@pytest.mark.postgres
def test_postgres_second_registry_cannot_collect_the_root(tmp_path):
    if not os.environ.get("POSTGRES_TEST_DATABASE_URL"):
        pytest.skip("Set POSTGRES_TEST_DATABASE_URL to a disposable PostgreSQL database")
    first, first_url, first_schema = open_postgres()
    second, second_url, second_schema = open_postgres()
    try:
        root = tmp_path / "artifacts"
        reference = LocalArtifactStore(root, first).write_table(pa.table({"n": [1]}))
        with pytest.raises(ValueError, match="registry"):
            LocalArtifactStore(root, second).write_table(pa.table({"n": [1]}))
        release_artifact(first, reference.sha256, publication_holder(reference.sha256))
        apply_retention(
            first,
            RetentionPolicy(orphan_artifact_min_age=0),
            artifact_root=root,
            dry_run=False,
        )
        fence = read_fence(root)
        assert fence is not None
        with pytest.raises(ValueError, match="registry"):
            apply_retention(
                second,
                RetentionPolicy(orphan_artifact_min_age=0),
                artifact_root=root,
                dry_run=False,
            )
        assert read_fence(root) == fence
        assert not (root / FENCE_NAME).is_symlink()
    finally:
        _drop_schema(first_url, first_schema)
        _drop_schema(second_url, second_schema)


def test_gc_on_a_second_root_does_not_delete_it(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/registry.sqlite")
    first = tmp_path / "first"
    second = tmp_path / "second"
    reference = LocalArtifactStore(first, database).write_table(pa.table({"n": [1]}))
    second.mkdir()
    orphan = second / f"{reference.sha256}.arrow"
    orphan.write_bytes(reference.local_path().read_bytes())
    with pytest.raises(ValueError, match="root"):
        apply_retention(
            database,
            RetentionPolicy(orphan_artifact_min_age=0),
            artifact_root=second,
            dry_run=True,
        )
    assert orphan.is_file()
    assert reference.local_path().is_file()
