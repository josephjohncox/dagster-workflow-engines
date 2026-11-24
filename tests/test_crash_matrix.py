"""Process kills at durable commit boundaries. Ordering uses barriers, not sleeps."""

import json
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.faults import clear_fault_hooks, install_fault_hook
from workflow_ipc.flight import Receipt
from workflow_ipc.mailbox import Delivery, Mailbox, StaleLeaseError, dispatch_one
from workflow_ipc.messages import decode

from tests.crashlib import child_env, kill_group, open_logged_process, wait_ready, wait_until


def _kill_at(tmp_path: Path, mode: str, fault: str, env: dict) -> None:
    barrier = tmp_path / "barrier"
    process = open_logged_process(
        [sys.executable, "-m", "tests.crash_child", mode],
        child_env(
            {
                "CRASH_BARRIER_DIR": str(barrier),
                "CRASH_FAULT": fault,
                "CRASH_PUBLISHED": str(tmp_path / "published.json"),
                **env,
            }
        ),
        tmp_path / f"{mode}-{fault}.log",
    )
    try:
        wait_ready(barrier, fault)
        kill_group(process)
        assert process.returncode != 0
        assert not (tmp_path / "published.json").exists()
    finally:
        if process.poll() is None:
            kill_group(process)


def _checkpoint_row(url: str, key: str):
    with Database(url).transaction() as tx:
        return tx.execute(
            "SELECT result FROM datafusion_checkpoints WHERE submission_key=?",
            (key,),
        ).fetchone()


def _assert_artifact_and_checkpoint_boundaries(tmp_path: Path, database_url: str) -> None:
    root = tmp_path / "artifacts"
    _kill_at(
        tmp_path / "before-rename",
        "artifact",
        "after_artifact_file_fsync_before_rename",
        {"CRASH_ARTIFACT_ROOT": str(root)},
    )
    assert list(root.glob("*.arrow")) == []

    renamed = tmp_path / "renamed"
    renamed_root = renamed / "artifacts"
    _kill_at(
        renamed,
        "artifact",
        "after_artifact_rename_before_dir_fsync",
        {"CRASH_ARTIFACT_ROOT": str(renamed_root)},
    )
    published = LocalArtifactStore(renamed_root).write_table(pa.table({"value": [1]}))
    assert published.local_path().read_bytes()

    before_key = "before-" + uuid4().hex
    before = tmp_path / "before-commit"
    counter = before / "computes"
    after_key = "after-" + uuid4().hex
    after = tmp_path / "after-commit"
    after_counter = after / "computes"
    if database_url.startswith("sqlite:///"):
        before_url = database_url
        after_url = f"sqlite:///{after}/checkpoint.db"
        schemas: list[tuple[str, str]] = []
        drop_schema = None
    else:
        # Each artifact root needs its own registry. A shared PostgreSQL schema
        # would also keep a root path from an earlier process.
        from tests.durable_database import _drop_schema, open_postgres

        before_db, before_admin, before_schema = open_postgres()
        after_db, after_admin, after_schema = open_postgres()
        before_url = before_db.url
        after_url = after_db.url
        schemas = [(before_admin, before_schema), (after_admin, after_schema)]
        drop_schema = _drop_schema
    try:
        _kill_at(
            before,
            "checkpoint",
            "after_artifact_before_checkpoint_commit",
            {
                "CRASH_DATABASE_URL": before_url,
                "CRASH_ARTIFACT_ROOT": str(before / "artifacts"),
                "CRASH_COUNTER": str(counter),
                "CRASH_SUBMISSION_KEY": before_key,
            },
        )
        assert _checkpoint_row(before_url, before_key)[0] is None
        assert int(counter.read_text()) == 1

        from datafusion_workflows.runner import DataFusionRunner, Query

        def count(_name: str) -> None:
            current = int(counter.read_text()) if counter.exists() else 0
            counter.write_text(str(current + 1))

        install_fault_hook("before_stage_compute", count)
        try:
            runner = DataFusionRunner(
                Database(before_url), LocalArtifactStore(before / "artifacts")
            )
            recovered = runner.run(before_key, Query.sql("select cast(7 as bigint) as answer"))
        finally:
            clear_fault_hooks()
        assert recovered.local_path().exists()
        assert int(counter.read_text()) == 2
        assert LocalArtifactStore(before / "reader").read_table(recovered).to_pydict() == {
            "answer": [7]
        }

        _kill_at(
            after,
            "checkpoint",
            "after_checkpoint_commit",
            {
                "CRASH_DATABASE_URL": after_url,
                "CRASH_ARTIFACT_ROOT": str(after / "artifacts"),
                "CRASH_COUNTER": str(after_counter),
                "CRASH_SUBMISSION_KEY": after_key,
            },
        )
        stored = _checkpoint_row(after_url, after_key)
        assert stored[0] is not None
        reference = ArtifactRef.from_dict(json.loads(stored[0]))
        again = DataFusionRunner(Database(after_url), LocalArtifactStore(after / "artifacts")).run(
            after_key, Query.sql("select cast(7 as bigint) as answer")
        )
        assert again == reference
        assert int(after_counter.read_text()) == 1
    finally:
        if drop_schema is not None:
            for admin_url, schema in schemas:
                drop_schema(admin_url, schema)


def _assert_mailbox_boundaries(tmp_path: Path, database_url: str) -> None:
    inbox_name = "inbox-" + uuid4().hex
    inbox_dir = tmp_path / "inbox"
    _kill_at(
        inbox_dir,
        "inbox",
        "after_inbox_commit_before_receipt",
        {"CRASH_DATABASE_URL": database_url, "CRASH_MAILBOX": inbox_name},
    )
    box = Mailbox(Database(database_url), inbox_name)
    with Database(database_url).transaction() as tx:
        body = tx.execute(
            "SELECT body FROM workflow_messages WHERE mailbox=?",
            (inbox_name,),
        ).fetchone()
    assert body is not None
    message = decode(bytes(body[0]))
    assert box.put(message) is False
    delivery = box.claim()
    assert delivery is not None
    box.ack(delivery)

    claim_name = "claim-" + uuid4().hex
    claim_dir = tmp_path / "claim"
    _kill_at(
        claim_dir,
        "claim",
        "after_claim_commit_before_return",
        {
            "CRASH_DATABASE_URL": database_url,
            "CRASH_MAILBOX": claim_name,
            "CRASH_LEASE_SECONDS": "0.4",
        },
    )
    with Database(database_url).transaction() as tx:
        row = tx.execute(
            "SELECT body, token, lease_until FROM workflow_messages WHERE mailbox=?",
            (claim_name,),
        ).fetchone()
    assert row is not None
    message, token, lease_until = decode(bytes(row[0])), row[1], row[2]
    assert token
    wait_until(lambda: time.time() >= lease_until, message="lease deadline")
    claimed = Mailbox(Database(database_url), claim_name)
    stale = Delivery(message, token, 1)
    replacement = claimed.claim()
    assert replacement is not None and replacement.token != token and replacement.attempts == 2
    with pytest.raises(StaleLeaseError):
        claimed.ack(stale)
    claimed.ack(replacement)

    out_name, in_name = "out-" + uuid4().hex, "in-" + uuid4().hex
    _kill_at(
        tmp_path / "outbox",
        "outbox",
        "after_durable_receipt_before_outbox_ack",
        {
            "CRASH_DATABASE_URL": database_url,
            "CRASH_OUTBOX": out_name,
            "CRASH_INBOX": in_name,
            "CRASH_LEASE_SECONDS": "0.4",
        },
    )
    with Database(database_url).transaction() as tx:
        lease = tx.execute(
            "SELECT lease_until FROM workflow_messages WHERE mailbox=? AND done=0",
            (out_name,),
        ).fetchone()
    assert lease is not None
    wait_until(lambda: time.time() >= lease[0], message="outbox lease deadline")
    database = Database(database_url)
    outbox, inbox = Mailbox(database, out_name), Mailbox(database, in_name)

    def deliver(item):
        assert inbox.put(item) is False
        return Receipt(item.message_id, True)

    assert dispatch_one(outbox, deliver)
    assert outbox.claim() is None
    received = inbox.claim()
    assert received is not None
    inbox.ack(received)


def test_sqlite_crash_boundaries(tmp_path):
    url = f"sqlite:///{tmp_path}/state.db"
    _assert_artifact_and_checkpoint_boundaries(tmp_path / "stages", url)
    _assert_mailbox_boundaries(tmp_path / "mail", f"sqlite:///{tmp_path}/mail.db")


def _load_pg_env() -> None:
    """Fill missing lane URLs from ``RECOVERY_PG_ENV`` when the caller set that path.

    Already-supplied URLs win. There is no machine-specific fallback, and a
    present URL must not be turned into a skip.
    """
    if os.environ.get("POSTGRES_TEST_DATABASE_URL") and os.environ.get("DBOS_TEST_DATABASE_URL"):
        return
    path = os.environ.get("RECOVERY_PG_ENV")
    if not path:
        return
    file = Path(path)
    if not file.is_file():
        pytest.fail("RECOVERY_PG_ENV does not name a readable env file")
    for raw in file.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        key, separator, value = line.partition("=")
        if separator:
            os.environ.setdefault(key.strip(), value.strip().strip("'\""))


@pytest.mark.integration
@pytest.mark.postgres
def test_postgres_crash_boundaries(tmp_path):
    _load_pg_env()
    url = os.environ.get("POSTGRES_TEST_DATABASE_URL")
    if not url:
        pytest.fail("POSTGRES_TEST_DATABASE_URL missing from the private lane")
    _assert_artifact_and_checkpoint_boundaries(tmp_path / "stages", url)
    _assert_mailbox_boundaries(tmp_path / "mail", url)
