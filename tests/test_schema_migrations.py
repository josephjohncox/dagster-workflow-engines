"""Versioned upgrades from the baseline CREATE TABLE schemas."""

import hashlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from uuid import uuid4

import pyarrow as pa
import pytest
from dagster_workflow_engines.core import Bindings, Coordinator, Submission
from dagster_workflow_engines.messages import ControlHandler
from dagster_workflow_engines.persistence import migrate_persistence as migrate_dagster
from datafusion_workflows.runner import (
    CHECKPOINTS_SCHEMA,
    DataFusionRunner,
    Query,
)
from datafusion_workflows.runner import (
    migrate_persistence as migrate_datafusion,
)
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.mailbox import MAILBOX_SCHEMA, Mailbox
from workflow_ipc.messages import Envelope, canonical_json, encode, fingerprint
from workflow_ipc.migrations import (
    Migration,
    Schema,
    SchemaVersionError,
    installed_version,
    migrate,
)

from tests.durable_database import (
    checkpoint_columns,
    create_baseline,
    durable_db,
    table_names,
)
from tests.test_core import MemoryEngine

assert durable_db


def test_failed_migration_rolls_back_and_later_version_stays_unapplied(durable_db):
    def create(tx) -> None:
        tx.execute("CREATE TABLE migration_kept (id INTEGER PRIMARY KEY)")

    def fail(tx) -> None:
        tx.execute("CREATE TABLE migration_lost (id INTEGER PRIMARY KEY)")
        tx.execute("INSERT INTO migration_lost (id, missing) VALUES (1, 1)")

    namespace = "test.rollback." + uuid4().hex
    migrate(durable_db, Schema(namespace, (Migration(1, create),)))
    with pytest.raises(Exception, match="missing"):
        migrate(durable_db, Schema(namespace, (Migration(1, create), Migration(2, fail))))
    assert installed_version(durable_db, namespace) == 1
    assert "migration_kept" in table_names(durable_db)
    assert "migration_lost" not in table_names(durable_db)


def test_future_schema_version_is_rejected_without_rewrite(durable_db):
    def create(tx) -> None:
        tx.execute("CREATE TABLE future_probe (id INTEGER PRIMARY KEY)")
        tx.execute("INSERT INTO future_probe (id) VALUES (7)")

    namespace = "test.future." + uuid4().hex
    schema = Schema(namespace, (Migration(1, create),))
    assert migrate(durable_db, schema) == 1
    with durable_db.transaction() as tx:
        tx.execute("UPDATE schema_migrations SET version=9 WHERE namespace=?", (namespace,))
    with pytest.raises(SchemaVersionError, match="newer"):
        migrate(durable_db, schema)
    with durable_db.transaction() as tx:
        assert tx.execute("SELECT id FROM future_probe").fetchone()[0] == 7
    assert installed_version(durable_db, namespace) == 9


def test_concurrent_namespaces_share_one_bootstrap_lock(durable_db):
    creators = (
        lambda tx: tx.execute("CREATE TABLE boot_0 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_1 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_2 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_3 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_4 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_5 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_6 (id INTEGER PRIMARY KEY)"),
        lambda tx: tx.execute("CREATE TABLE boot_7 (id INTEGER PRIMARY KEY)"),
    )

    def migrate_one(index: int) -> int:
        return migrate(
            durable_db,
            Schema("test.bootstrap." + str(index), (Migration(1, creators[index]),)),
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        versions = list(pool.map(migrate_one, range(8)))
    assert versions == [1] * 8
    names = table_names(durable_db)
    assert {f"boot_{index}" for index in range(8)} <= names
    assert "schema_migrations" in names


def test_concurrent_startup_migrates_once(durable_db):
    message = Envelope.json("event", "same-key", {"n": 1}, message_id="same-message")

    def open_and_put(_worker: int) -> bool:
        return Mailbox(durable_db, "inbox").put(message)

    with ThreadPoolExecutor(max_workers=8) as pool:
        accepted = sum(pool.map(open_and_put, range(12)))
    assert accepted == 1
    assert installed_version(durable_db, MAILBOX_SCHEMA.namespace) == 1
    assert Mailbox(durable_db, "inbox").claim() is not None


BASELINE_REQUEST = '{"payload":{"n":1},"queue":"dagster","workflow":"workflow"}'
BASELINE_REQUEST_DIGEST = "b09ae9b6ebf43560a8077412ec0b0cd9434e6ab84a9b7a572441fcfc0b262d38"
BASELINE_EXECUTION_ID = "dw-be24dc4a2b6b72badd8513454946ab8fc3c8647e952eb3ebca85cd5326e8a737"


def test_baseline_rows_survive_upgrade(durable_db, tmp_path):
    create_baseline(durable_db)
    message = Envelope.json("event", "orders:1", {"n": 1}, message_id="message-1")
    body = encode(message)
    digest = hashlib.sha256(body).hexdigest()
    engine = MemoryEngine()
    submission = Submission("workflow", {"n": 1}, queue="dagster")
    # Literal bytes and identities written by the baseline release, not derived by
    # the code under test.
    request = BASELINE_REQUEST
    binding_digest = BASELINE_REQUEST_DIGEST
    execution_id = BASELINE_EXECUTION_ID
    assert submission.canonical_request == request.encode()
    assert submission.digest == binding_digest
    reply = Envelope.json(
        "workflow.reply.v1",
        message.submission_key,
        {"kept": True},
        message_id="reply-1",
        created_at=message.created_at,
    )
    store = LocalArtifactStore(tmp_path / "artifacts")
    seeded = store.write_table(pa.table({"kept": [1]}))
    query = Query.sql("select 42 as replaced")
    checkpoint_digest = fingerprint({"query": asdict(query), "inputs": {}})
    with durable_db.transaction() as tx:
        tx.execute(
            """INSERT INTO workflow_messages
            (mailbox, message_id, digest, body, available_at) VALUES (?, ?, ?, ?, ?)""",
            ("inbox", message.message_id, digest, body, 10),
        )
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                engine.identity,
                "orders:1",
                execution_id,
                binding_digest,
                request,
                "pending",
                1,
            ),
        )
        tx.execute(
            "INSERT INTO workflow_control_replies VALUES (?, ?, ?, ?)",
            (engine.identity, message.message_id, digest, encode(reply)),
        )
        tx.execute(
            "INSERT INTO datafusion_checkpoints (submission_key, digest, result) VALUES (?, ?, ?)",
            ("stage:1", checkpoint_digest, canonical_json(seeded.to_dict()).decode()),
        )
        tx.execute("INSERT INTO datafusion_pipelines VALUES (?, ?)", ("pipe:1", "digest"))
    mailbox = Mailbox(durable_db, "inbox")
    assert not mailbox.put(message)
    delivery = mailbox.claim()
    assert delivery is not None and delivery.message == message
    bindings = Bindings(durable_db)
    reservation = bindings.reserve(engine.identity, "orders:1", submission)
    assert reservation.execution.execution_id == execution_id
    assert reservation.submission == submission
    handler = ControlHandler(Coordinator(engine, bindings), durable_db)
    assert handler(message) == reply
    assert engine.executions == {}
    versions = migrate_datafusion(durable_db)
    assert versions[CHECKPOINTS_SCHEMA.namespace] == 2
    assert {"inputs", "completed_at"} <= checkpoint_columns(durable_db)
    runner = DataFusionRunner(durable_db, store)
    assert runner.run("stage:1", query) == seeded
    assert runner.artifacts.read_table(seeded).to_pydict() == {"kept": [1]}
    with durable_db.transaction() as tx:
        stored = tx.execute(
            "SELECT digest FROM datafusion_pipelines WHERE submission_key=?",
            ("pipe:1",),
        ).fetchone()[0]
    assert stored == "digest"
    assert migrate_dagster(durable_db)["dagster_workflow_engines.bindings"] == 2
