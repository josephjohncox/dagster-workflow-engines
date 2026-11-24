"""Small transactional seam shared by mailboxes, execution bindings, and checkpoints."""

import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, LiteralString


class Database:
    """File-backed SQLite for local use, or PostgreSQL with the postgres extra.

    Connections are transaction-scoped, so instances can be used by worker threads.
    No in-memory SQLite: reopening a connection must not lose durable state.
    """

    def __init__(self, url: str):
        self.url = url
        self.postgres = url.startswith(("postgresql://", "postgres://"))
        if not self.postgres:
            if not url.startswith("sqlite:///") or url == "sqlite:///:memory:":
                raise ValueError("Use sqlite:///path or postgresql://...")
            self.path = str(Path(url.removeprefix("sqlite:///")).resolve())
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def transaction(self):
        if self.postgres:
            import psycopg

            connection = psycopg.connect(self.url)
        else:
            connection = _connect_sqlite(self.path)
        try:
            yield Session(connection, self.postgres)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()


def _connect_sqlite(path: str) -> sqlite3.Connection:
    """Open SQLite and take the writer lock, retrying a busy first connection.

    ``PRAGMA journal_mode=WAL`` can raise ``database is locked`` immediately
    while another connection is still starting. The busy timeout does not
    always cover that pragma, so the whole open is retried.
    """
    deadline = time.monotonic() + 30
    while True:
        connection = sqlite3.connect(path, timeout=30)
        try:
            connection.execute("PRAGMA busy_timeout=30000")
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            connection.close()
            if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)
            continue
        return connection


class Session:
    def __init__(self, connection: Any, postgres: bool):
        self.connection = connection
        self.postgres = postgres

    def execute(self, sql: LiteralString, parameters: tuple = ()):
        # Only internal literal SQL templates cross this seam. Runtime values
        # are always sent separately as driver-bound parameters.
        if self.postgres:
            sql = sql.replace("?", "%s").replace(" BLOB", " BYTEA")
        return self.connection.execute(sql, parameters)
