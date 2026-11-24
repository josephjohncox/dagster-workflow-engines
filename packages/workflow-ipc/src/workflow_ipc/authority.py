"""One persistent registry for each artifact root, and one root for each registry.

Identity is an opaque UUID in ``artifact_authority``. It is not a hash of the
database URL, so password rotation and ``postgres://`` versus ``postgresql://``
aliases keep the same authority. The root fence ``.artifact-authority`` records
that UUID. Unbound readers may still open files. Writes on a fenced root must
present the same registry or they fail before a reference is returned.

Every critical section that needs both locks takes the root flock first and the
database publication lock second. Do not invert that order.
"""

import fcntl
import json
import os
import re
import stat
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from workflow_ipc.database import Database, Session
from workflow_ipc.messages import canonical_json
from workflow_ipc.publications import (
    ensure_artifact_registry,
    legacy_holder,
    lock_artifact_publication,
    pin_in_transaction,
    register_published,
)

FENCE_NAME = ".artifact-authority"
_REGISTRY_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")


def bind_root(database: Database, root: Path) -> str:
    """Claim ``root`` for this database or refuse a conflicting claim."""
    directory = existing_directory(root)
    ensure_artifact_registry(database)
    with exclusive_root(directory), database.transaction() as tx:
        lock_artifact_publication(tx)
        recheck_root(tx, directory, adopt=True)
        return _identity(tx)


def reject_unmanaged_write(root: Path) -> None:
    """Fail before an unmanaged writer replaces bytes on a managed root."""
    directory = existing_directory(root)
    with exclusive_root(directory):
        owner = read_fence(directory)
        if owner is not None:
            raise ValueError(
                "Refusing unmanaged publication on a managed artifact root; "
                "this directory is bound to a registry"
            )


def prepare_publication(database: Database, root: Path, digest: str, format: str) -> None:
    """Commit intent before the content-addressed name becomes visible.

    A file that already exists without a registry row keeps a legacy pin. That
    pin survives release of the publication holder, so adoption cannot forget
    the earlier reference. A row left by a crashed attempt is ours and is not
    given a new legacy pin.
    """
    if format not in {"arrow", "parquet"}:
        raise ValueError("Unsupported artifact format")
    directory = existing_directory(root)
    ensure_artifact_registry(database)
    with exclusive_root(directory), database.transaction() as tx:
        lock_artifact_publication(tx)
        recheck_root(tx, directory, adopt=True)
        row = tx.execute(
            "SELECT state, unlinked_at FROM artifact_objects WHERE digest=?",
            (digest,),
        ).fetchone()
        target = directory / f"{digest}.{format}"
        exists = regular_file(target)
        if row is None and exists:
            tx.execute(
                """INSERT INTO artifact_objects
                    (digest, format, state, retired_at, unlinked_at)
                    VALUES (?, ?, 'publishing', NULL, NULL)""",
                (digest, format),
            )
            pin_in_transaction(tx, digest, legacy_holder(digest), opaque=True)
            return
        if row is None:
            tx.execute(
                """INSERT INTO artifact_objects
                    (digest, format, state, retired_at, unlinked_at)
                    VALUES (?, ?, 'publishing', NULL, NULL)""",
                (digest, format),
            )


def pin_authoritative(
    database: Database, digest: str, holder: str, *, opaque: bool = False
) -> None:
    """Pin only while the bytes are still present and retirement is not acknowledged."""
    ensure_artifact_registry(database)
    root = recorded_root(database)
    if root is None:
        with database.transaction() as tx:
            lock_artifact_publication(tx)
            _pin_in_root(tx, None, digest, holder, opaque=opaque)
        return
    with exclusive_root(root), database.transaction() as tx:
        lock_artifact_publication(tx)
        recheck_root(tx, root, adopt=False)
        current = recorded_root_in(tx)
        if current != root:
            raise ValueError("Registry is already bound to a different artifact root")
        _pin_in_root(tx, root, digest, holder, opaque=opaque)


def recorded_root(database: Database) -> Path | None:
    ensure_artifact_registry(database)
    with database.transaction() as tx:
        lock_artifact_publication(tx)
        return recorded_root_in(tx)


def recheck_root(tx: Session, root: Path, *, adopt: bool) -> None:
    """Re-read the fence. Caller holds the flock and the database lock.

    ``adopt=False`` is the dry-run path: a missing fence is not written and an
    unsafe fence is refused. A foreign registry never becomes ours.
    """
    identity = _identity(tx)
    recorded = recorded_root_in(tx)
    if recorded is not None and recorded != root:
        raise ValueError("Registry is already bound to a different artifact root")
    owner = read_fence(root)
    if owner is not None and owner != identity:
        raise ValueError("Artifact root is owned by a different registry")
    if not adopt:
        return
    if owner is None:
        write_fence(root, identity)
    if recorded_root_in(tx) is None:
        tx.execute(
            "UPDATE artifact_authority SET root_path=? WHERE singleton=1",
            (str(root),),
        )


@contextmanager
def exclusive_root(root: Path) -> Generator[Path]:
    """Exclusive flock on the directory inode. Acquire this before any database lock.

    The lock is the directory itself, so a dry-run does not create a lock file.
    """
    directory = existing_directory(root)
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        try:
            yield directory
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def existing_directory(root: Path) -> Path:
    if root.is_symlink():
        raise ValueError("Artifact root must not be a symlink")
    if not root.is_dir():
        raise ValueError("Artifact root must be an existing directory")
    return root.resolve()


def read_fence(root: Path) -> str | None:
    path = root / FENCE_NAME
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Artifact authority fence must be a regular file")
    try:
        payload = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ValueError("Artifact authority fence is unreadable") from exc
    if not isinstance(payload, dict):
        raise ValueError("Artifact authority fence is unreadable")
    identity = payload.get("registry_id")
    if not isinstance(identity, str) or _REGISTRY_ID.fullmatch(identity) is None:
        raise ValueError("Artifact authority fence does not name a registry")
    return identity


def write_fence(root: Path, identity: str) -> None:
    if _REGISTRY_ID.fullmatch(identity) is None:
        raise ValueError("Artifact authority fence does not name a registry")
    payload = canonical_json({"registry_id": identity}) + b"\n"
    temporary = root / f".artifact-authority.{uuid4().hex}.tmp"
    descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o644)
    try:
        os.write(descriptor, payload)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    os.replace(temporary, root / FENCE_NAME)
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def regular_file(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return stat.S_ISREG(info.st_mode)


def _pin_in_root(
    tx: Session,
    root: Path | None,
    digest: str,
    holder: str,
    *,
    opaque: bool,
) -> None:
    existing = tx.execute(
        "SELECT format, unlinked_at FROM artifact_objects WHERE digest=?",
        (digest,),
    ).fetchone()
    if existing is not None and existing[1] is not None:
        raise ValueError("Cannot pin a digest whose bytes were already unlinked")
    if root is not None:
        if existing is None:
            present = regular_file(root / f"{digest}.arrow") or regular_file(
                root / f"{digest}.parquet"
            )
        else:
            present = regular_file(root / f"{digest}.{existing[0]}")
        if not present:
            raise ValueError("Cannot pin a digest whose bytes were already unlinked")
    if existing is None:
        if root is None:
            raise ValueError("Cannot pin a digest when no artifact root is recorded")
        fmt = "arrow"
        if root is not None and regular_file(root / f"{digest}.parquet"):
            fmt = "parquet"
        register_published(tx, digest, fmt)
        # First adoption of bytes this registry did not publish. The caller's
        # holder can be released without making those bytes collectable.
        pin_in_transaction(tx, digest, legacy_holder(digest), opaque=True)
    pin_in_transaction(tx, digest, holder, opaque=opaque)


def _identity(tx: Session) -> str:
    row = tx.execute("SELECT registry_id FROM artifact_authority WHERE singleton=1").fetchone()
    if row is None or _REGISTRY_ID.fullmatch(str(row[0])) is None:
        raise ValueError("Artifact registry identity is missing")
    return str(row[0])


def recorded_root_in(tx: Session) -> Path | None:
    row = tx.execute("SELECT root_path FROM artifact_authority WHERE singleton=1").fetchone()
    if row is None or row[0] is None:
        return None
    return Path(str(row[0]))
