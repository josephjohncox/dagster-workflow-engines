"""Explicit artifact publication, pin, and pending-lease registry.

Garbage collection may delete only objects this registry has published and then
released. A file that was never adopted stays on disk: another database or an
opaque engine history may still name it, and this registry cannot see that.
Pending writers lease the temp name before returning it. Pins survive in this
database even when the real reference lives somewhere else.

Retirement is durable and committed before any unlink. Republishing the same
digest clears that retirement under the artifact lock.
"""

import time
from uuid import uuid4

from workflow_ipc.database import Database, Session
from workflow_ipc.migrations import Migration, Schema, lock_namespace, migrate

ARTIFACT_LOCK = "workflow_ipc.artifact_gc"
ARTIFACT_SCHEMA = Schema(
    "workflow_ipc.artifacts",
    (
        Migration(1, lambda tx: _create_artifact_registry(tx)),
        Migration(2, lambda tx: _create_authority(tx)),
    ),
)


def publication_holder(digest: str) -> str:
    return f"publication:{digest}"


def checkpoint_holder(submission_key: str) -> str:
    return f"checkpoint:{submission_key}"


def history_holder(submission_key: str, scope: str | None = None) -> str:
    """Opaque pin for a result returned into one native engine history.

    ``scope`` distinguishes engines. Temporal and DBOS each pin
    ``history:{scope}:{submission_key}``. Releasing one does not release the
    other. Checkpoint expiration releases neither. The holder is not a
    credential and is not written into ``ArtifactRef``.
    """
    _check_history_part(submission_key, "submission_key")
    if scope is None:
        return f"history:{submission_key}"
    if not scope or len(scope) > 40 or any(character in scope for character in "/\\:\x00"):
        raise ValueError("history scope cannot be used as a history pin holder")
    return f"history:{scope}:{submission_key}"


def _check_history_part(value: str, label: str) -> None:
    if not value or len(value) > 200 or any(character in value for character in "/\\\x00"):
        raise ValueError(f"{label} cannot be used as a history pin holder")


def legacy_holder(digest: str) -> str:
    """Opaque pin for bytes that already existed before this registry adopted them.

    Releasing the publication holder must not collect those bytes. Release this
    holder only when every pre-existing reference is gone.
    """
    _check_digest(digest)
    return f"legacy:{digest}"


def ensure_artifact_registry(database: Database) -> int:
    return migrate(database, ARTIFACT_SCHEMA)


def lock_artifact_publication(tx: Session) -> None:
    """Serialize publication, retirement, and unlink across connections."""
    lock_namespace(tx, ARTIFACT_LOCK)
    if not tx.postgres:
        return
    if _registry_ready(tx):
        tx.execute("LOCK TABLE artifact_objects IN ROW EXCLUSIVE MODE")
        tx.execute("LOCK TABLE artifact_pins IN ROW EXCLUSIVE MODE")
        tx.execute("LOCK TABLE artifact_leases IN ROW EXCLUSIVE MODE")
    if _table_exists(tx, "datafusion_checkpoints"):
        tx.execute("LOCK TABLE datafusion_checkpoints IN ROW EXCLUSIVE MODE")


def lease_pending(database: Database, name: str, *, seconds: float = 3600) -> str:
    """Record a live writer for a `.pending-*` file. The lease commits on its own."""
    _check_pending_name(name)
    if seconds <= 0:
        raise ValueError("seconds must be positive")
    ensure_artifact_registry(database)
    token = str(uuid4())
    with database.transaction() as tx:
        lock_artifact_publication(tx)
        tx.execute(
            """INSERT INTO artifact_leases (name, token, lease_until, released, retired)
            VALUES (?, ?, ?, 0, 0)
            ON CONFLICT(name) DO UPDATE SET token=excluded.token, lease_until=excluded.lease_until,
            released=0, retired=0""",
            (name, token, time.time() + seconds),
        )
    return token


def release_pending(database: Database, name: str) -> None:
    """Mark a pending lease finished. The file is not removed here."""
    _check_pending_name(name)
    ensure_artifact_registry(database)
    with database.transaction() as tx:
        lock_artifact_publication(tx)
        release_pending_in_transaction(tx, name)


def pin_artifact(database: Database, digest: str, holder: str, *, opaque: bool = False) -> None:
    """Hold a digest for a reference this database might not otherwise see.

    Opaque holders are for engine history or another database. Releasing the pin
    is the caller's statement that the reference is gone. Bytes that were
    already unlinked, including a crash that removed the file before
    ``unlinked_at`` was acknowledged, cannot be pinned back into existence.
    """
    _check_digest(digest)
    _check_holder(holder)
    # Imported lazily: authority takes the filesystem lock before this database.
    from workflow_ipc.authority import pin_authoritative

    pin_authoritative(database, digest, holder, opaque=opaque)


def release_artifact(database: Database, digest: str, holder: str) -> None:
    """Drop one holder. The file stays until a later committed retirement unlinks it."""
    _check_digest(digest)
    _check_holder(holder)
    ensure_artifact_registry(database)
    with database.transaction() as tx:
        lock_artifact_publication(tx)
        release_in_transaction(tx, digest, holder)


def register_published(tx: Session, digest: str, format: str) -> None:
    """Adopt a digest as managed and cancel any unlinked retirement."""
    _check_digest(digest)
    if format not in {"arrow", "parquet"}:
        raise ValueError("Unsupported artifact format")
    tx.execute(
        """INSERT INTO artifact_objects (digest, format, state, retired_at, unlinked_at)
        VALUES (?, ?, 'published', NULL, NULL)
        ON CONFLICT(digest) DO UPDATE SET format=excluded.format, state='published',
        retired_at=NULL, unlinked_at=NULL""",
        (digest, format),
    )


def pin_in_transaction(tx: Session, digest: str, holder: str, *, opaque: bool = False) -> None:
    _check_digest(digest)
    _check_holder(holder)
    tx.execute(
        """INSERT INTO artifact_pins (digest, holder, opaque) VALUES (?, ?, ?)
        ON CONFLICT(digest, holder) DO UPDATE SET opaque=excluded.opaque""",
        (digest, holder, 1 if opaque else 0),
    )


def release_in_transaction(tx: Session, digest: str, holder: str) -> None:
    tx.execute(
        "DELETE FROM artifact_pins WHERE digest=? AND holder=?",
        (digest, holder),
    )


def release_pending_in_transaction(tx: Session, name: str) -> None:
    _check_pending_name(name)
    tx.execute(
        """UPDATE artifact_leases SET released=1, lease_until=?
        WHERE name=? AND retired=0""",
        (time.time(), name),
    )


def _create_artifact_registry(tx: Session) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS artifact_objects (
        digest TEXT PRIMARY KEY,
        format TEXT NOT NULL,
        state TEXT NOT NULL,
        retired_at DOUBLE PRECISION,
        unlinked_at DOUBLE PRECISION
    )""")
    tx.execute("""CREATE TABLE IF NOT EXISTS artifact_pins (
        digest TEXT NOT NULL,
        holder TEXT NOT NULL,
        opaque INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (digest, holder)
    )""")
    tx.execute("""CREATE TABLE IF NOT EXISTS artifact_leases (
        name TEXT PRIMARY KEY,
        token TEXT NOT NULL,
        lease_until DOUBLE PRECISION,
        released INTEGER NOT NULL DEFAULT 0,
        retired INTEGER NOT NULL DEFAULT 0
    )""")


def _create_authority(tx: Session) -> None:
    """One opaque registry id per database. The id is not derived from the URL."""
    tx.execute("""CREATE TABLE IF NOT EXISTS artifact_authority (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        registry_id TEXT NOT NULL,
        root_path TEXT
    )""")
    row = tx.execute("SELECT registry_id FROM artifact_authority WHERE singleton=1").fetchone()
    if row is None:
        tx.execute(
            """INSERT INTO artifact_authority (singleton, registry_id, root_path)
            VALUES (1, ?, NULL)""",
            (str(uuid4()),),
        )


def _check_digest(digest: str) -> None:
    if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
        raise ValueError("Invalid SHA-256")


def _check_holder(holder: str) -> None:
    if not holder or len(holder) > 300 or "/" in holder or "\\" in holder:
        raise ValueError("Artifact pin holder is invalid")


def _check_pending_name(name: str) -> None:
    if (
        not name.startswith(".pending-")
        or name in {".", ".."}
        or "/" in name
        or "\\" in name
        or len(name) > 300
    ):
        raise ValueError("Pending artifact name is invalid")


def _registry_ready(tx: Session) -> bool:
    return _table_exists(tx, "artifact_objects") and _table_exists(tx, "artifact_pins")


def _table_exists(tx: Session, name: str) -> bool:
    if tx.postgres:
        row = tx.execute(
            """SELECT 1 FROM information_schema.tables
            WHERE table_schema=current_schema() AND table_name=?""",
            (name,),
        ).fetchone()
    else:
        row = tx.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (name,),
        ).fetchone()
    return row is not None
