"""Immutable, content-addressed Arrow/Parquet files for single-host development."""

import hashlib
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow as pa

from workflow_ipc.authority import (
    bind_root,
    exclusive_root,
    prepare_publication,
    read_fence,
    recheck_root,
    reject_unmanaged_write,
)
from workflow_ipc.database import Database
from workflow_ipc.faults import fault_point
from workflow_ipc.publications import (
    lease_pending,
    lock_artifact_publication,
    pin_in_transaction,
    publication_holder,
    register_published,
    release_pending_in_transaction,
)


@dataclass(frozen=True)
class ArtifactRef:
    uri: str
    sha256: str
    format: str = "arrow"

    def __post_init__(self) -> None:
        if self.format not in {"arrow", "parquet"}:
            raise ValueError("Unsupported artifact format")
        if len(self.sha256) != 64 or any(c not in "0123456789abcdef" for c in self.sha256):
            raise ValueError("Invalid SHA-256")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict) -> "ArtifactRef":
        return cls(**value)

    def local_path(self) -> Path:
        uri = urlparse(self.uri)
        if uri.scheme != "file" or uri.netloc not in {"", "localhost"}:
            raise ValueError("This local artifact adapter requires a file:// URI")
        path = Path(unquote(uri.path))
        if file_digest(path) != self.sha256:
            raise ValueError(f"Artifact checksum mismatch: {self.uri}")
        return path


def file_digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


@dataclass(frozen=True)
class StagedArtifact:
    """A fsynced temp file that is not yet a published content-addressed name."""

    path: Path
    sha256: str
    format: str = "arrow"


def _fsync_directory(directory: Path) -> None:
    handle = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


class LocalArtifactStore:
    """All participating processes must share this directory.

    Files are fsynced, renamed atomically, then the directory is fsynced before
    publishing a reference. This is not a remote object store.
    """

    def __init__(self, root: str | Path, database: Database | None = None):
        candidate = Path(root)
        if candidate.is_symlink():
            raise ValueError("Artifact root must not be a symlink")
        self.root = candidate.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.database = database
        if database is not None:
            bind_root(database, self.root)

    def stage_batches(
        self,
        schema: pa.Schema,
        batches,
        *,
        database: Database | None = None,
    ) -> StagedArtifact:
        """Fsync an unpublished temp file and lease that name when a registry is bound."""
        authority = self.database if database is None else database
        if authority is None:
            reject_unmanaged_write(self.root)
        else:
            bind_root(authority, self.root)
        fd, temporary = tempfile.mkstemp(dir=self.root, prefix=".pending-")
        path = Path(temporary)
        try:
            with os.fdopen(fd, "wb") as sink:
                with pa.ipc.new_file(sink, schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)
                sink.flush()
                fault_point("before_artifact_file_fsync")
                os.fsync(sink.fileno())
                fault_point("after_artifact_file_fsync_before_rename")
            staged = StagedArtifact(path, file_digest(path))
        except BaseException:
            path.unlink(missing_ok=True)
            raise
        if authority is not None:
            lease_pending(authority, staged.path.name)
        return staged

    def publish(
        self,
        staged: StagedArtifact,
        *,
        database: Database | None = None,
        bound: bool = False,
    ) -> ArtifactRef:
        """Rename a staged file into its content address.

        When ``bound`` is false and a registry is in use, registration commits
        in this call. ``bound`` means the caller already holds the root flock
        and will register inside its own database transaction.
        """
        if staged.format != "arrow":
            raise ValueError("Publishing a staged artifact only supports arrow")
        authority = self.database if database is None else database
        if bound:
            self._reject_foreign_fence(authority)
            return self._rename(staged)
        if authority is None:
            with exclusive_root(self.root):
                owner = read_fence(self.root)
                if owner is not None:
                    raise ValueError(
                        "Refusing unmanaged publication on a managed artifact root; "
                        "this directory is bound to a registry"
                    )
                return self._rename(staged)
        prepare_publication(authority, self.root, staged.sha256, staged.format)
        with exclusive_root(self.root), authority.transaction() as tx:
            lock_artifact_publication(tx)
            recheck_root(tx, self.root, adopt=True)
            reference = self._rename(staged)
            register_published(tx, reference.sha256, reference.format)
            pin_in_transaction(tx, reference.sha256, publication_holder(reference.sha256))
            release_pending_in_transaction(tx, staged.path.name)
        return reference

    def _reject_foreign_fence(self, authority: Database | None) -> None:
        owner = read_fence(self.root)
        if authority is None:
            if owner is not None:
                raise ValueError(
                    "Refusing unmanaged publication on a managed artifact root; "
                    "this directory is bound to a registry"
                )
            return
        if owner is None:
            raise ValueError("Artifact root is not bound to this registry")

    def _rename(self, staged: StagedArtifact) -> ArtifactRef:
        target = self.root / f"{staged.sha256}.arrow"
        os.replace(staged.path, target)
        fault_point("after_artifact_rename_before_dir_fsync")
        _fsync_directory(self.root)
        fault_point("after_artifact_dir_fsync")
        return ArtifactRef(target.as_uri(), staged.sha256)

    def write_batches(self, schema: pa.Schema, batches) -> ArtifactRef:
        staged = self.stage_batches(schema, batches)
        try:
            if self.database is None:
                # Unmanaged publication. Retention will not delete this file.
                return self.publish(staged)
            prepare_publication(self.database, self.root, staged.sha256, staged.format)
            with exclusive_root(self.root), self.database.transaction() as tx:
                lock_artifact_publication(tx)
                recheck_root(tx, self.root, adopt=True)
                reference = self.publish(staged, database=self.database, bound=True)
                register_published(tx, reference.sha256, reference.format)
                pin_in_transaction(tx, reference.sha256, publication_holder(reference.sha256))
                release_pending_in_transaction(tx, staged.path.name)
            return reference
        finally:
            staged.path.unlink(missing_ok=True)

    def write_table(self, table: pa.Table) -> ArtifactRef:
        return self.write_batches(table.schema, table.to_batches())

    def read_table(self, reference: ArtifactRef) -> pa.Table:
        path = reference.local_path()
        if reference.format == "parquet":
            import pyarrow.parquet as parquet

            return parquet.read_table(path)
        with pa.memory_map(str(path), "r") as source:
            return pa.ipc.open_file(source).read_all()
