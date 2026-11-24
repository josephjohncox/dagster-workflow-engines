"""Transactional, namespaced schema migrations for SQLite and PostgreSQL.

Baseline installations created tables with ``CREATE TABLE IF NOT EXISTS`` and no
version record. Those databases are version 0. Migration 1 is that baseline DDL,
so upgrading records a version without rewriting rows. Later migrations run only
in order. A database newer than this process fails before any statement runs.

Concurrent migrators take a PostgreSQL transaction advisory lock (SQLite's
``BEGIN IMMEDIATE`` writer lock is the equivalent). Each ``migrate`` call is one
transaction: a failed statement rolls the version write and DDL back together.
Migration bodies are static callables so SQL text is not assembled from input.
"""

from collections.abc import Callable
from dataclasses import dataclass

from workflow_ipc.database import Database, Session


class SchemaVersionError(RuntimeError):
    """This process cannot use the database's recorded schema version."""


@dataclass(frozen=True)
class Migration:
    """One contiguous schema version. ``apply`` runs, then the version is recorded."""

    version: int
    apply: Callable[[Session], None]


@dataclass(frozen=True)
class Schema:
    namespace: str
    migrations: tuple[Migration, ...]

    def __post_init__(self) -> None:
        if not self.namespace or any(ch.isspace() for ch in self.namespace):
            raise ValueError("Schema namespace must be a non-empty identifier")
        versions = [step.version for step in self.migrations]
        if versions != list(range(1, len(versions) + 1)):
            raise ValueError(f"{self.namespace} migrations must be contiguous and start at 1")

    @property
    def version(self) -> int:
        return self.migrations[-1].version


def lock_namespace(tx: Session, namespace: str) -> None:
    """Serialize migration and retention critical sections across connections.

    SQLite callers already hold the database writer lock for the transaction.
    PostgreSQL advisory locks are transaction-scoped and survive only until commit.
    """
    if tx.postgres:
        tx.execute("SELECT pg_advisory_xact_lock(hashtext(?))", (namespace,))


def migrate(database: Database, schema: Schema) -> int:
    """Apply any pending migrations. Return the installed version for ``schema``."""
    with database.transaction() as tx:
        # The version table is shared. A per-namespace lock is not enough:
        # two namespaces can race on the first CREATE TABLE.
        lock_namespace(tx, "schema_migrations:bootstrap")
        lock_namespace(tx, f"schema:{schema.namespace}")
        _ensure_version_table(tx)
        current = _version(tx, schema.namespace)
        if current > schema.version:
            raise SchemaVersionError(
                f"{schema.namespace} schema version {current} is newer than supported "
                f"version {schema.version}"
            )
        for step in schema.migrations:
            if step.version <= current:
                continue
            if step.version != current + 1:
                raise SchemaVersionError(
                    f"{schema.namespace} cannot apply version {step.version} from {current}"
                )
            step.apply(tx)
            current = step.version
            tx.execute(
                """INSERT INTO schema_migrations (namespace, version) VALUES (?, ?)
                ON CONFLICT (namespace) DO UPDATE SET version=excluded.version""",
                (schema.namespace, current),
            )
        return current


def migrate_all(database: Database, schemas: tuple[Schema, ...]) -> dict[str, int]:
    """Migrate each namespace independently. Recovery tests can pass a schema tuple."""
    return {schema.namespace: migrate(database, schema) for schema in schemas}


def installed_version(database: Database, namespace: str) -> int | None:
    """Return the recorded version, or None when the namespace has never been migrated."""
    with database.transaction() as tx:
        lock_namespace(tx, f"schema:{namespace}")
        if not _table_exists(tx, "schema_migrations"):
            return None
        found = _version(tx, namespace)
        return found or None


def _ensure_version_table(tx: Session) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS schema_migrations (
        namespace TEXT PRIMARY KEY,
        version INTEGER NOT NULL CHECK (version >= 1)
    )""")


def _version(tx: Session, namespace: str) -> int:
    row = tx.execute(
        "SELECT version FROM schema_migrations WHERE namespace=?",
        (namespace,),
    ).fetchone()
    return 0 if row is None else int(row[0])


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
