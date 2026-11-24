"""SQLite files and private PostgreSQL schemas for migration and retention tests."""

import os
import re
import sqlite3
from collections.abc import Iterator
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import pytest
from workflow_ipc.database import Database

_SCHEMA_NAME = re.compile(r"wf_[0-9a-f]{32}\Z")


def _sqlite(tmp_path) -> Database:
    return Database(f"sqlite:///{tmp_path / 'durable.sqlite'}")


def _require_postgres_url() -> str:
    url = os.environ.get("POSTGRES_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set POSTGRES_TEST_DATABASE_URL to a disposable PostgreSQL database")
    return url


def _check_schema_name(schema: str) -> str:
    if _SCHEMA_NAME.fullmatch(schema) is None:
        raise ValueError("Unexpected PostgreSQL test schema name")
    return schema


def _create_schema(url: str, schema: str) -> None:
    _run_schema_statement(url, _check_schema_name(schema), create=True)


def _drop_schema(url: str, schema: str) -> None:
    _run_schema_statement(url, _check_schema_name(schema), create=False)


def _run_schema_statement(url: str, schema: str, *, create: bool) -> None:
    """Quote the schema on the server. The name is a bound parameter, not SQL text."""
    import psycopg

    with psycopg.connect(url) as connection:
        connection.execute("SELECT set_config('wf.schema', %s, false)", (schema,))
        if create:
            connection.execute(
                """DO $$
                BEGIN
                  EXECUTE format('CREATE SCHEMA %I', current_setting('wf.schema'));
                END
                $$"""
            )
            return
        connection.execute(
            """DO $$
            BEGIN
              EXECUTE format('DROP SCHEMA IF EXISTS %I CASCADE', current_setting('wf.schema'));
            END
            $$"""
        )


def _namespaced_url(url: str, schema: str) -> str:
    parts = urlsplit(url)
    if not isinstance(parts.query, str) or not isinstance(parts.scheme, str):
        raise TypeError("Expected a text PostgreSQL URL")
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    option = f"-csearch_path={_check_schema_name(schema)}"
    previous = query.get("options")
    query["options"] = f"{previous} {option}".strip() if previous else option
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def open_postgres() -> tuple[Database, str, str]:
    from uuid import uuid4

    url = _require_postgres_url()
    schema = "wf_" + uuid4().hex
    _create_schema(url, schema)
    database = Database(_namespaced_url(url, schema))
    with database.transaction() as tx:
        selected = tx.execute("SELECT current_schema()").fetchone()[0]
    if selected != schema:
        _drop_schema(url, schema)
        raise RuntimeError("PostgreSQL test connection did not select its private schema")
    return database, url, schema


def create_baseline(database: Database) -> None:
    """Install the historical unversioned tables, not the current migrator."""
    if database.postgres:
        _create_baseline_postgres(database.url)
        return
    _create_baseline_sqlite(database.path)


def _create_baseline_sqlite(path: str) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute("""CREATE TABLE workflow_messages (
            mailbox TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
            body BLOB NOT NULL, available_at DOUBLE PRECISION NOT NULL,
            lease_until DOUBLE PRECISION, token TEXT, attempts INTEGER NOT NULL DEFAULT 0,
            done INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (mailbox, message_id)
        )""")
        connection.execute("""CREATE TABLE workflow_bindings (
            engine TEXT NOT NULL, submission_key TEXT NOT NULL,
            execution_id TEXT NOT NULL UNIQUE, digest TEXT NOT NULL, request TEXT NOT NULL,
            state TEXT NOT NULL, submitted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (engine, submission_key)
        )""")
        connection.execute("""CREATE TABLE workflow_control_replies (
            handler TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
            reply BLOB, PRIMARY KEY (handler, message_id)
        )""")
        connection.execute("""CREATE TABLE datafusion_checkpoints (
            submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT
        )""")
        connection.execute("""CREATE TABLE datafusion_pipelines (
            submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL
        )""")


def _create_baseline_postgres(url: str) -> None:
    import psycopg

    with psycopg.connect(url) as connection:
        connection.execute("""CREATE TABLE workflow_messages (
            mailbox TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
            body BYTEA NOT NULL, available_at DOUBLE PRECISION NOT NULL,
            lease_until DOUBLE PRECISION, token TEXT, attempts INTEGER NOT NULL DEFAULT 0,
            done INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (mailbox, message_id)
        )""")
        connection.execute("""CREATE TABLE workflow_bindings (
            engine TEXT NOT NULL, submission_key TEXT NOT NULL,
            execution_id TEXT NOT NULL UNIQUE, digest TEXT NOT NULL, request TEXT NOT NULL,
            state TEXT NOT NULL, submitted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (engine, submission_key)
        )""")
        connection.execute("""CREATE TABLE workflow_control_replies (
            handler TEXT NOT NULL, message_id TEXT NOT NULL, digest TEXT NOT NULL,
            reply BYTEA, PRIMARY KEY (handler, message_id)
        )""")
        connection.execute("""CREATE TABLE datafusion_checkpoints (
            submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT
        )""")
        connection.execute("""CREATE TABLE datafusion_pipelines (
            submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL
        )""")


def checkpoint_columns(database: Database) -> set[str]:
    with database.transaction() as tx:
        if database.postgres:
            rows = tx.execute(
                """SELECT column_name FROM information_schema.columns
                WHERE table_schema=current_schema()
                AND table_name='datafusion_checkpoints'"""
            ).fetchall()
            return {row[0] for row in rows}
        rows = tx.execute("PRAGMA table_info(datafusion_checkpoints)").fetchall()
        return {row[1] for row in rows}


def table_names(database: Database) -> set[str]:
    with database.transaction() as tx:
        if database.postgres:
            rows = tx.execute(
                """SELECT table_name FROM information_schema.tables
                WHERE table_schema=current_schema()"""
            ).fetchall()
        else:
            rows = tx.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {row[0] for row in rows}


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param(
            "postgres",
            marks=(pytest.mark.integration, pytest.mark.postgres),
        ),
    ]
)
def durable_db(request, tmp_path) -> Iterator[Database]:
    if request.param == "sqlite":
        yield _sqlite(tmp_path)
        return
    database, url, schema = open_postgres()
    try:
        yield database
    finally:
        _drop_schema(url, schema)
