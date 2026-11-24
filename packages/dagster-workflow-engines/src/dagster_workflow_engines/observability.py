"""Redacted binding status. Payloads, URLs, and credentials are not part of the report."""

import json
import re
from collections import Counter

from workflow_ipc.database import Database
from workflow_ipc.migrations import installed_version

from dagster_workflow_engines.core import BINDINGS_SCHEMA, Coordinator
from dagster_workflow_engines.reconcile import iter_bindings

_USERINFO = re.compile(r"(://[^/\s:@]+:)([^@/\s]+)")


def redact(text: str, secrets: tuple[str, ...] = ()) -> str:
    """Remove URL passwords and caller-supplied secret values from one string."""
    cleaned = _USERINFO.sub(r"\1[redacted]", text)
    for secret in secrets:
        if secret:
            cleaned = cleaned.replace(secret, "[redacted]")
    return cleaned


def status_report(coordinator: Coordinator) -> dict:
    """Local binding counts. This does not call the durable engine."""
    return binding_status(coordinator.bindings.database, coordinator.engine.identity)


def binding_status(database: Database, identity: str) -> dict:
    """Read one engine's bindings. This does not migrate or open an engine client.

    A baseline table without ``dagster_applied`` is still readable. Missing means
    the terminal result has not been recorded as applied. No column is added.
    """
    version = installed_version(database, BINDINGS_SCHEMA.namespace)
    columns = _binding_columns(database)
    if "workflow_bindings" not in _table_names(database) or "submission_key" not in columns:
        return _empty_status(identity, version)
    applied_column = "dagster_applied" in columns
    with database.transaction() as tx:
        if applied_column:
            rows = tx.execute(
                """SELECT submission_key, execution_id, state, submitted, dagster_applied, request
                FROM workflow_bindings WHERE engine=? ORDER BY submission_key""",
                (identity,),
            ).fetchall()
        else:
            rows = tx.execute(
                """SELECT submission_key, execution_id, state, submitted, 0, request
                FROM workflow_bindings WHERE engine=? ORDER BY submission_key""",
                (identity,),
            ).fetchall()
    counts: Counter[str] = Counter()
    details = []
    unapplied = 0
    for key, execution_id, state, submitted, applied, body in rows:
        counts[str(state)] += 1
        workflow = _workflow_name(body)
        terminal = state in {"succeeded", "failed", "canceled"}
        if terminal and not applied and str(key).startswith("dagster:run:"):
            unapplied += 1
        details.append(
            {
                "key": key,
                "execution_id": execution_id,
                "state": state,
                "submitted": bool(submitted),
                "dagster_applied": bool(applied),
                "workflow": workflow,
            }
        )
    version = installed_version(database, BINDINGS_SCHEMA.namespace)
    return {
        "identity": identity,
        "bindings": {name: counts.get(name, 0) for name in _STATES},
        "unapplied_terminal": unapplied,
        "schema_version": version,
        "details": details,
    }


_STATES = ("pending", "running", "succeeded", "failed", "canceled", "unknown")


def health_report(coordinator: Coordinator, *, secrets: tuple[str, ...] = ()) -> dict:
    """Check each binding independently. One engine error does not skip the rest."""
    report = status_report(coordinator)
    failures = []
    for execution in iter_bindings(coordinator):
        try:
            state = coordinator.status(execution)
        except Exception as exc:
            failures.append(
                {
                    "key": execution.key,
                    "execution_id": execution.execution_id,
                    "error": type(exc).__name__,
                    "message": redact(str(exc), secrets),
                }
            )
            continue
        report_state = state.value
        for detail in report["details"]:
            if detail["execution_id"] == execution.execution_id:
                detail["state"] = report_state
    refreshed = Counter(detail["state"] for detail in report["details"])
    report["bindings"] = {name: refreshed.get(name, 0) for name in _STATES}
    report["unapplied_terminal"] = sum(
        1
        for detail in report["details"]
        if detail["state"] in {"succeeded", "failed", "canceled"}
        and not detail["dagster_applied"]
        and str(detail["key"]).startswith("dagster:run:")
    )
    report["ok"] = not failures
    report["engine_reachable"] = True
    report["failures"] = failures
    return report


def _empty_status(identity: str, version: int | None) -> dict:
    return {
        "identity": identity,
        "bindings": {name: 0 for name in _STATES},
        "unapplied_terminal": 0,
        "schema_version": version,
        "details": [],
    }


def _bindings_table(database: Database) -> bool:
    return "workflow_bindings" in _table_names(database)


def _table_names(database: Database) -> set[str]:
    with database.transaction() as tx:
        if database.postgres:
            rows = tx.execute(
                """SELECT table_name FROM information_schema.tables
                WHERE table_schema=current_schema()"""
            ).fetchall()
        else:
            rows = tx.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {str(row[0]) for row in rows}


def _binding_columns(database: Database) -> set[str]:
    if not _bindings_table(database):
        return set()
    with database.transaction() as tx:
        if database.postgres:
            rows = tx.execute(
                """SELECT column_name FROM information_schema.columns
                WHERE table_schema=current_schema() AND table_name='workflow_bindings'"""
            ).fetchall()
            return {str(row[0]) for row in rows}
        rows = tx.execute("PRAGMA table_info(workflow_bindings)").fetchall()
    return {str(row[1]) for row in rows}


def _workflow_name(body: str) -> str | None:
    try:
        request = json.loads(body)
    except ValueError:
        return None
    if isinstance(request, dict) and isinstance(request.get("workflow"), str):
        return request["workflow"]
    return None
