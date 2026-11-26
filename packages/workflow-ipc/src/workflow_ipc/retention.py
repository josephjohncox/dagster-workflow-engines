"""Explicit retention and conservative artifact garbage collection.

Nothing is deleted or redacted unless a horizon is set and ``dry_run`` is false.
Identity and deduplication rows are never removed. Expired checkpoint results are
rewritten to an explicit marker; runners must fail instead of recomputing them.

Artifact bytes are removed only after a committed retirement row. Rollback of
that retirement leaves the file in place, so a restored reference cannot point
at data this process already unlinked. ``finish_retired_artifacts`` repeats the
unlink after a crash. Unknown files and live pending leases are not deleted:
age alone is not proof that a reference is gone, including references stored in
another database or in opaque engine history.

This module never opens Temporal or DBOS history tables.
"""

import os
import re
import stat
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import LiteralString

from workflow_ipc.authority import exclusive_root, recheck_root
from workflow_ipc.database import Database, Session
from workflow_ipc.faults import fault_point
from workflow_ipc.messages import canonical_json
from workflow_ipc.publications import (
    ARTIFACT_LOCK,
    checkpoint_holder,
    ensure_artifact_registry,
    lock_artifact_publication,
    release_in_transaction,
)
from workflow_ipc.retirement_policy import pending_retirable, published_retirable
from workflow_ipc.retirement_steps import RetiredEntryPort, finish_entry

__all__ = [
    "ARTIFACT_LOCK",
    "RetentionExpired",
    "RetentionPlan",
    "RetentionPolicy",
    "apply_retention",
    "commit_retention",
    "expired_marker",
    "finish_retired_artifacts",
    "is_expired_result",
    "lock_artifact_publication",
]

_HEX_DIGEST = re.compile(rb"[0-9a-f]{64}")
_PUBLISHED_NAME = re.compile(r"[0-9a-f]{64}\.(?:arrow|parquet)\Z")
_REFERENCE_TABLES = (
    "dagster_trigger_requests",
    "datafusion_checkpoints",
    "datafusion_pipelines",
    "workflow_bindings",
    "workflow_control_replies",
    "workflow_messages",
)
_SHARE_LOCKS: dict[str, LiteralString] = {
    "dagster_trigger_requests": "LOCK TABLE dagster_trigger_requests IN SHARE MODE",
    "datafusion_checkpoints": "LOCK TABLE datafusion_checkpoints IN SHARE MODE",
    "datafusion_pipelines": "LOCK TABLE datafusion_pipelines IN SHARE MODE",
    "workflow_bindings": "LOCK TABLE workflow_bindings IN SHARE MODE",
    "workflow_control_replies": "LOCK TABLE workflow_control_replies IN SHARE MODE",
    "workflow_messages": "LOCK TABLE workflow_messages IN SHARE MODE",
}


class RetentionExpired(RuntimeError):
    """A checkpoint result was explicitly expired. Recompute is not allowed."""


@dataclass(frozen=True)
class RetentionPolicy:
    """Horizons are seconds of age. ``None`` disables that action.

    ``orphan_artifact_min_age`` only delays deletion of managed artifacts whose
    pins have been released and that this database no longer references. It does
    not make an unknown file collectable. ``pending_artifact_min_age`` applies
    only to pending names whose lease was released or has expired.
    """

    orphan_artifact_min_age: float | None = None
    pending_artifact_min_age: float | None = None
    redact_done_message_bodies_after: float | None = None
    expire_checkpoint_results_after: float | None = None

    def __post_init__(self) -> None:
        for name in (
            "orphan_artifact_min_age",
            "pending_artifact_min_age",
            "redact_done_message_bodies_after",
            "expire_checkpoint_results_after",
        ):
            value = getattr(self, name)
            if value is not None and value < 0:
                raise ValueError(f"{name} cannot be negative")


@dataclass(frozen=True)
class RetentionPlan:
    dry_run: bool
    redacted_messages: tuple[tuple[str, str], ...]
    expired_checkpoints: tuple[str, ...]
    artifact_deletions: tuple[str, ...]
    pending_deletions: tuple[str, ...]
    preserved_artifacts: tuple[str, ...]
    skipped_unsafe: tuple[str, ...]
    blocked: tuple[str, ...]


def expired_marker(expired_at: float) -> str:
    return canonical_json({"retention": "expired", "expired_at": expired_at}).decode()


def is_expired_result(body: str) -> bool:
    import json

    try:
        value = json.loads(body)
    except (TypeError, ValueError):
        return False
    return isinstance(value, dict) and value.get("retention") == "expired"


def apply_retention(
    database: Database,
    policy: RetentionPolicy,
    *,
    artifact_root: str | Path | None = None,
    dry_run: bool = True,
    now: float | None = None,
    before_commit: Callable[[], None] | None = None,
) -> RetentionPlan:
    """Plan retention. Apply it only when ``dry_run`` is explicitly false.

    Reference changes and retirement rows commit before any unlink. A later
    ``finish_retired_artifacts`` call, including the one at the end of a real
    apply, removes bytes for retirements that stayed unpinned.
    """
    if before_commit is not None and dry_run:
        raise ValueError("before_commit only applies when dry_run is false")
    moment = time.time() if now is None else now
    root = None if artifact_root is None else _real_directory(Path(artifact_root))
    ensure_artifact_registry(database)
    if root is not None and not dry_run and before_commit is None:
        finish_retired_artifacts(database, root, now=moment)
    plan = commit_retention(
        database,
        policy,
        artifact_root=root,
        dry_run=dry_run,
        now=moment,
        before_commit=before_commit,
    )
    if root is not None and not dry_run and before_commit is None and not plan.blocked:
        finish_retired_artifacts(database, root, now=moment)
    return plan


def commit_retention(
    database: Database,
    policy: RetentionPolicy,
    *,
    artifact_root: str | Path | None = None,
    dry_run: bool = True,
    now: float | None = None,
    before_commit: Callable[[], None] | None = None,
) -> RetentionPlan:
    """Commit redaction, expiration, and retirement. Does not unlink files."""
    moment = time.time() if now is None else now
    root = None if artifact_root is None else _real_directory(Path(artifact_root))
    ensure_artifact_registry(database)
    if root is None:
        return _commit_retention_locked(
            database,
            policy,
            root=None,
            dry_run=dry_run,
            moment=moment,
            before_commit=before_commit,
        )
    with exclusive_root(root):
        return _commit_retention_locked(
            database,
            policy,
            root=root,
            dry_run=dry_run,
            moment=moment,
            before_commit=before_commit,
        )


def _commit_retention_locked(
    database: Database,
    policy: RetentionPolicy,
    *,
    root: Path | None,
    dry_run: bool,
    moment: float,
    before_commit: Callable[[], None] | None,
) -> RetentionPlan:
    """Caller already holds the root flock when ``root`` is set."""
    with database.transaction() as tx:
        lock_artifact_publication(tx)
        if root is not None:
            # Dry-run inspects the fence and does not claim an unbound root.
            recheck_root(tx, root, adopt=not dry_run)
        _lock_reference_tables(tx)
        blocked = _legacy_checkpoint_block(tx)
        redactions = _done_messages(tx, policy, moment)
        expirations = _expiring_checkpoints(tx, policy, moment)
        if not dry_run:
            _redact_messages(tx, redactions)
            _expire_checkpoints(tx, expirations, moment)
        protected = _protected_digests(tx)
        pinned = _pinned_digests(tx)
        managed = _managed_published(tx)
        active_leases, expired_leases = _lease_names(tx, moment)
        blocked_now = _legacy_checkpoint_block(tx)
        deletions: list[str] = []
        pending: list[str] = []
        preserved: list[str] = []
        unsafe: list[str] = []
        if root is not None:
            deletions, pending, preserved, unsafe = _classify_files(
                root,
                policy,
                protected,
                pinned,
                managed,
                active_leases,
                expired_leases,
                blocked_now,
                moment,
            )
            if not dry_run and not blocked_now:
                _retire_published(tx, deletions, moment)
                _retire_pending(tx, pending, moment)
        if before_commit is not None:
            before_commit()
        return RetentionPlan(
            dry_run=dry_run,
            redacted_messages=tuple(redactions),
            expired_checkpoints=tuple(expirations),
            artifact_deletions=tuple(deletions),
            pending_deletions=tuple(pending),
            preserved_artifacts=tuple(preserved),
            skipped_unsafe=tuple(unsafe),
            blocked=tuple(dict.fromkeys((*blocked, *blocked_now))),
        )


def finish_retired_artifacts(
    database: Database,
    artifact_root: str | Path,
    *,
    now: float | None = None,
) -> tuple[str, ...]:
    """Unlink files whose retirement already committed and is still unpinned.

    ``unlinked_at`` commits before the directory lock is released and before any
    unlink. A crash in between leaves the acknowledgement; the next call removes
    the bytes. A republish or live pin observed on restart keeps the file.
    """
    moment = time.time() if now is None else now
    root = _real_directory(Path(artifact_root))
    ensure_artifact_registry(database)
    with exclusive_root(root), database.transaction() as tx:
        lock_artifact_publication(tx)
        recheck_root(tx, root, adopt=True)
        protected = _protected_digests(tx)
        rows = tx.execute(
            """SELECT digest, format FROM artifact_objects
            WHERE state='retired' AND unlinked_at IS NULL
            ORDER BY digest"""
        ).fetchall()
        for digest, _fmt in rows:
            if _digest_still_live(tx, str(digest), protected, moment):
                tx.execute(
                    """UPDATE artifact_objects
                    SET state='published', retired_at=NULL, unlinked_at=NULL
                    WHERE digest=?""",
                    (digest,),
                )
                continue
            tx.execute(
                """UPDATE artifact_objects SET unlinked_at=?
                WHERE digest=? AND state='retired' AND unlinked_at IS NULL""",
                (moment, digest),
            )
    fault_point("after_unlinked_ack_before_unlink")
    removed: list[str] = []
    with exclusive_root(root), database.transaction() as tx:
        lock_artifact_publication(tx)
        recheck_root(tx, root, adopt=True)
        protected = _protected_digests(tx)
        rows = tx.execute(
            """SELECT digest, format FROM artifact_objects
            WHERE state='retired' AND unlinked_at IS NOT NULL
            ORDER BY digest"""
        ).fetchall()
        for digest, fmt in rows:
            finish_entry(_RetiredEntry(tx, root, str(digest), str(fmt), protected, moment, removed))
        leases = tx.execute(
            "SELECT name FROM artifact_leases WHERE retired=1 ORDER BY name"
        ).fetchall()
        for (name,) in leases:
            pending_name = str(name)
            if _entry_kind(root, pending_name) == "file" and pending_name.startswith(".pending-"):
                _unlink_all(root, (pending_name,))
                removed.append(pending_name)
            tx.execute(
                "DELETE FROM artifact_leases WHERE name=? AND retired=1",
                (pending_name,),
            )
    return tuple(removed)


class _RetiredEntry(RetiredEntryPort):
    """One retired row, selected under the root lock and open transaction.

    The verified ``finish_entry`` decides the order: recheck, then revert a live
    digest or remove the bytes of a clear one. Each method checks the stage its
    contract assumes and moves ``stage`` only after its effect succeeded.
    """

    def __init__(
        self,
        tx: Session,
        root: Path,
        digest: str,
        fmt: str,
        protected: set[str],
        now: float,
        removed: list[str],
    ) -> None:
        super().__init__()
        self._tx = tx
        self._root = root
        self._digest = digest
        self._fmt = fmt
        self._protected = protected
        self._now = now
        self._removed = removed

    def _require(self, stage: int) -> None:
        if self.stage != stage:
            raise RuntimeError(f"Retired entry step is out of order at stage {self.stage}")

    def recheck_live(self) -> bool:
        self._require(0)
        live = _digest_still_live(self._tx, self._digest, self._protected, self._now)
        self.stage = 1 if live else 2
        return live

    def revert(self) -> None:
        self._require(1)
        self._tx.execute(
            """UPDATE artifact_objects
            SET state='published', retired_at=NULL, unlinked_at=NULL
            WHERE digest=?""",
            (self._digest,),
        )
        self.stage = 3

    def unlink(self) -> None:
        self._require(2)
        name = f"{self._digest}.{self._fmt}"
        if _entry_kind(self._root, name) == "file":
            _unlink_all(self._root, (name,))
            self._removed.append(name)
        self.stage = 4


def _real_directory(root: Path) -> Path:
    if root.is_symlink():
        raise ValueError("Artifact root must not be a symlink")
    if not root.is_dir():
        raise ValueError("Artifact root must be an existing directory")
    return root.resolve()


def _lock_reference_tables(tx: Session) -> None:
    if not tx.postgres:
        return
    for name in _REFERENCE_TABLES:
        if _table_exists(tx, name):
            tx.execute(_SHARE_LOCKS[name])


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


def _checkpoint_columns(tx: Session) -> set[str]:
    if tx.postgres:
        rows = tx.execute(
            """SELECT column_name FROM information_schema.columns
            WHERE table_schema=current_schema() AND table_name='datafusion_checkpoints'"""
        ).fetchall()
        return {str(row[0]) for row in rows}
    rows = tx.execute("PRAGMA table_info(datafusion_checkpoints)").fetchall()
    return {str(row[1]) for row in rows}


def _legacy_checkpoint_block(tx: Session) -> tuple[str, ...]:
    if not _table_exists(tx, "datafusion_checkpoints"):
        return ()
    columns = _checkpoint_columns(tx)
    if "inputs" not in columns:
        unknown = tx.execute(
            "SELECT 1 FROM datafusion_checkpoints WHERE result IS NULL LIMIT 1"
        ).fetchone()
    else:
        unknown = tx.execute(
            """SELECT 1 FROM datafusion_checkpoints
            WHERE result IS NULL AND inputs IS NULL LIMIT 1"""
        ).fetchone()
    if unknown is None:
        return ()
    return ("incomplete checkpoint has no recorded inputs; refusing artifact deletion",)


def _done_messages(tx: Session, policy: RetentionPolicy, now: float) -> list[tuple[str, str]]:
    if policy.redact_done_message_bodies_after is None or not _table_exists(
        tx, "workflow_messages"
    ):
        return []
    cutoff = now - policy.redact_done_message_bodies_after
    # ``ack`` rewrites available_at to the completion time. The horizon is
    # therefore measured from acknowledgement, not from the original enqueue.
    rows = tx.execute(
        """SELECT mailbox, message_id FROM workflow_messages
        WHERE done=1 AND token IS NULL AND lease_until IS NULL
        AND length(body) > 0 AND available_at<=?
        ORDER BY mailbox, message_id""",
        (cutoff,),
    ).fetchall()
    return [(str(row[0]), str(row[1])) for row in rows]


def _redact_messages(tx: Session, identities: list[tuple[str, str]]) -> None:
    for mailbox, message_id in identities:
        tx.execute(
            """UPDATE workflow_messages SET body=?
            WHERE mailbox=? AND message_id=? AND done=1 AND token IS NULL
            AND lease_until IS NULL""",
            (b"", mailbox, message_id),
        )


def _expiring_checkpoints(tx: Session, policy: RetentionPolicy, now: float) -> list[str]:
    if policy.expire_checkpoint_results_after is None or not _table_exists(
        tx, "datafusion_checkpoints"
    ):
        return []
    if "completed_at" not in _checkpoint_columns(tx):
        return []
    cutoff = now - policy.expire_checkpoint_results_after
    rows = tx.execute(
        """SELECT submission_key, result FROM datafusion_checkpoints
        WHERE result IS NOT NULL AND completed_at IS NOT NULL AND completed_at<=?
        ORDER BY submission_key""",
        (cutoff,),
    ).fetchall()
    return [str(key) for key, result in rows if not is_expired_result(str(result))]


def _expire_checkpoints(tx: Session, keys: list[str], now: float) -> None:
    marker = expired_marker(now)
    for key in keys:
        row = tx.execute(
            "SELECT result FROM datafusion_checkpoints WHERE submission_key=?",
            (key,),
        ).fetchone()
        referenced: set[str] = set()
        if row is not None:
            _harvest(row[0], referenced)
        tx.execute(
            """UPDATE datafusion_checkpoints SET result=?
            WHERE submission_key=? AND result IS NOT NULL""",
            (marker, key),
        )
        holder = checkpoint_holder(key)
        for digest in referenced:
            release_in_transaction(tx, digest, holder)


def _pinned_digests(tx: Session) -> set[str]:
    if not _table_exists(tx, "artifact_pins"):
        return set()
    rows = tx.execute("SELECT digest FROM artifact_pins").fetchall()
    return {str(row[0]) for row in rows}


def _managed_published(tx: Session) -> set[str]:
    if not _table_exists(tx, "artifact_objects"):
        return set()
    rows = tx.execute("SELECT digest FROM artifact_objects WHERE state='published'").fetchall()
    return {str(row[0]) for row in rows}


def _lease_names(tx: Session, now: float) -> tuple[set[str], set[str]]:
    if not _table_exists(tx, "artifact_leases"):
        return set(), set()
    rows = tx.execute("SELECT name, lease_until, released, retired FROM artifact_leases").fetchall()
    active: set[str] = set()
    expired: set[str] = set()
    for name, lease_until, released, retired in rows:
        label = str(name)
        if int(retired):
            continue
        live = not int(released) and (lease_until is None or float(lease_until) > now)
        if live:
            active.add(label)
        else:
            expired.add(label)
    return active, expired


def _digest_still_live(tx: Session, digest: str, protected: set[str], now: float) -> bool:
    if digest in protected:
        return True
    row = tx.execute(
        "SELECT 1 FROM artifact_pins WHERE digest=? LIMIT 1",
        (digest,),
    ).fetchone()
    if row is not None:
        return True
    active, _expired = _lease_names(tx, now)
    return digest in active or f"{digest}.arrow" in active or f"{digest}.parquet" in active


def _retire_published(tx: Session, names: list[str], now: float) -> None:
    for name in names:
        digest, _separator, fmt = name.partition(".")
        tx.execute(
            """UPDATE artifact_objects SET state='retired', retired_at=?
            WHERE digest=? AND format=? AND state='published'""",
            (now, digest, fmt),
        )


def _retire_pending(tx: Session, names: list[str], now: float) -> None:
    del now
    for name in names:
        tx.execute(
            """UPDATE artifact_leases SET retired=1
            WHERE name=? AND retired=0""",
            (name,),
        )


def _protected_digests(tx: Session) -> set[str]:
    found: set[str] = set()
    if _table_exists(tx, "dagster_trigger_requests"):
        for row in tx.execute("SELECT * FROM dagster_trigger_requests").fetchall():
            for value in row:
                _harvest(value, found)
    if _table_exists(tx, "datafusion_checkpoints"):
        for row in tx.execute("SELECT * FROM datafusion_checkpoints").fetchall():
            for value in row:
                _harvest(value, found)
    if _table_exists(tx, "datafusion_pipelines"):
        for row in tx.execute("SELECT * FROM datafusion_pipelines").fetchall():
            for value in row:
                _harvest(value, found)
    if _table_exists(tx, "workflow_bindings"):
        for row in tx.execute("SELECT * FROM workflow_bindings").fetchall():
            for value in row:
                _harvest(value, found)
    if _table_exists(tx, "workflow_control_replies"):
        for row in tx.execute("SELECT * FROM workflow_control_replies").fetchall():
            for value in row:
                _harvest(value, found)
    if _table_exists(tx, "workflow_messages"):
        for row in tx.execute("SELECT * FROM workflow_messages").fetchall():
            for value in row:
                _harvest(value, found)
    return found


def _harvest(value: object, found: set[str]) -> None:
    if isinstance(value, str):
        data = value.encode()
    elif isinstance(value, bytes | memoryview):
        data = bytes(value)
    else:
        return
    found.update(match.decode() for match in _HEX_DIGEST.findall(data))


def _classify_files(
    root: Path,
    policy: RetentionPolicy,
    protected: set[str],
    pinned: set[str],
    managed: set[str],
    active_leases: set[str],
    expired_leases: set[str],
    blocked: tuple[str, ...],
    now: float,
) -> tuple[list[str], list[str], list[str], list[str]]:
    deletions: list[str] = []
    pending: list[str] = []
    preserved: list[str] = []
    unsafe: list[str] = []
    with os.scandir(root) as entries:
        names = sorted(entry.name for entry in entries)
    for name in names:
        kind = _entry_kind(root, name)
        if kind != "file":
            if kind == "unsafe":
                unsafe.append(name)
            continue
        path = root / name
        age = now - path.lstat().st_mtime
        published = _PUBLISHED_NAME.fullmatch(name)
        if published:
            digest = name.split(".", 1)[0]
            horizon = policy.orphan_artifact_min_age
            # Unmanaged files are not collectable. Another database or an opaque
            # history may still reference them, and age does not prove otherwise.
            if published_retirable(
                managed=digest in managed,
                pinned=digest in pinned,
                referenced=digest in protected,
                active_lease=name in active_leases,
                horizon_enabled=horizon is not None,
                aged=horizon is not None and age >= horizon,
                blocked=bool(blocked),
            ):
                deletions.append(name)
            else:
                preserved.append(name)
            continue
        if name.startswith(".pending-"):
            horizon = policy.pending_artifact_min_age
            if pending_retirable(
                active_lease=name in active_leases,
                expired_lease=name in expired_leases,
                horizon_enabled=horizon is not None,
                aged=horizon is not None and age >= horizon,
                blocked=bool(blocked),
            ):
                pending.append(name)
            else:
                preserved.append(name)
    return deletions, pending, preserved, unsafe


def _entry_kind(root: Path, name: str) -> str:
    if not name or "/" in name or "\\" in name or name in {".", ".."}:
        return "unsafe"
    path = root / name
    if path.parent != root:
        return "unsafe"
    try:
        info = path.lstat()
    except FileNotFoundError:
        return "missing"
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return "unsafe"
    return "file"


def _unlink_all(root: Path, names: tuple[str, ...]) -> None:
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for name in names:
            _unlink_one(directory, name)
    finally:
        os.close(directory)


def _unlink_one(directory: int, name: str) -> None:
    try:
        info = os.stat(name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return
    try:
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
    except OSError:
        return
    try:
        current = os.fstat(descriptor)
        if current.st_ino != info.st_ino or not stat.S_ISREG(current.st_mode):
            return
        os.unlink(name, dir_fd=directory)
    finally:
        os.close(descriptor)
