"""Applied Dagster terminals are not reopened, and status output stays redacted."""

import json
import os
import subprocess
import sys
from contextlib import contextmanager

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.core import Bindings, Coordinator, Status, Submission
from dagster_workflow_engines.observability import binding_status, health_report
from dagster_workflow_engines.reconcile import ReconciliationError, reconcile_runs
from dagster_workflow_engines.runtime import prepare_job, run_request
from workflow_ipc.database import Database
from workflow_ipc.migrations import installed_version

from examples.jobs import static_job
from tests.durable_database import create_baseline, durable_db
from tests.test_core import MemoryEngine

assert durable_db


def test_terminal_application_is_once_and_one_failure_does_not_block_another(tmp_path, monkeypatch):
    engine = MemoryEngine()
    coordinator = Coordinator(engine, Bindings(Database(f"sqlite:///{tmp_path}/bindings.db")))
    opens = {"count": 0}
    from dagster_workflow_engines import runtime

    @contextmanager
    def counting(request):
        opens["count"] += 1
        with runtime.open_run(request) as opened:
            yield opened

    monkeypatch.setattr("dagster_workflow_engines.reconcile.open_run", counting)
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run = prepare_job(instance, static_job)
        request = run_request(instance, run.run_id)
        good = coordinator.submit(
            f"dagster:run:{run.run_id}",
            Submission("dagster.pushdown.v1", request, "dagster"),
        )
        bad = coordinator.submit(
            "dagster:run:missing",
            Submission(
                "dagster.pushdown.v1",
                {"instance_ref": "not-a-run", "run_id": "missing"},
                "dagster",
            ),
        )
        engine.executions[good.execution_id] = Status.SUCCEEDED
        engine.executions[bad.execution_id] = Status.SUCCEEDED
        with pytest.raises(ReconciliationError) as caught:
            reconcile_runs(coordinator)
        assert {item["key"] for item in caught.value.failures} == {"dagster:run:missing"}
        finished = instance.get_run_by_id(run.run_id)
        assert finished is not None and finished.is_success
        assert opens["count"] == 2
        opens["count"] = 0
        with pytest.raises(ReconciliationError) as again:
            reconcile_runs(coordinator)
        assert {item["key"] for item in again.value.failures} == {"dagster:run:missing"}
        assert opens["count"] == 1


def test_health_isolates_a_binding_and_redacts_the_url_password(tmp_path):
    engine = MemoryEngine()

    def status(execution_id):
        if execution_id == bad.execution_id:
            raise ConnectionError("postgresql://app:hidden-password@db.example/workflows down")
        return engine.executions[execution_id]

    engine.status = status
    coordinator = Coordinator(engine, Bindings(Database(f"sqlite:///{tmp_path}/bindings.db")))
    good = coordinator.submit("orders:ok", Submission("workflow", {"n": 1}, "dagster"))
    bad = coordinator.submit("orders:bad", Submission("workflow", {"n": 2}, "dagster"))
    engine.executions[good.execution_id] = Status.RUNNING
    report = health_report(coordinator, secrets=("hidden-password",))
    rendered = json.dumps(report)
    assert report["ok"] is False
    assert {item["key"] for item in report["failures"]} == {"orders:bad"}
    assert "hidden-password" not in rendered
    assert "[redacted]" in rendered
    assert any(item["execution_id"] == good.execution_id for item in report["details"])


def test_status_cli_is_json_and_omits_secrets(tmp_path):
    secret = "super-secret-api-key"
    password = "hidden-password"
    env = os.environ.copy()
    env["WORKFLOW_DATABASE_URL"] = f"sqlite:///{tmp_path}/bindings.db"
    env["TEMPORAL_API_KEY"] = secret
    env["DBOS_DATABASE_URL"] = f"postgresql://app:{password}@db.example:5432/workflows"
    completed = subprocess.run(
        [sys.executable, "-m", "dagster_workflow_engines", "status", "--backend", "temporal"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert completed.returncode == 0, completed.stderr
    assert secret not in completed.stdout
    assert password not in completed.stdout
    assert "postgresql://" not in completed.stdout
    report = json.loads(completed.stdout)
    assert report["schema_version"] is None
    assert report["identity"] == "temporal:localhost:7233/default"
    assert report["unapplied_terminal"] == 0
    assert report["details"] == []
    assert "payload" not in completed.stdout
    with Database(env["WORKFLOW_DATABASE_URL"]).transaction() as tx:
        table = tx.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='workflow_bindings'"
        ).fetchone()
    assert table is None


def test_status_reads_an_existing_schema_without_changing_it(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/bindings.db")
    Bindings(database)
    before = installed_version(database, "dagster_workflow_engines.bindings")
    report = binding_status(database, "temporal:localhost:7233/default")
    assert report["schema_version"] == 2
    assert installed_version(database, "dagster_workflow_engines.bindings") == before


def test_status_reads_baseline_bindings_without_adding_columns(tmp_path):
    database = Database(f"sqlite:///{tmp_path}/bindings.db")
    with database.transaction() as tx:
        tx.execute(
            """CREATE TABLE workflow_bindings (
            engine TEXT NOT NULL, submission_key TEXT NOT NULL,
            execution_id TEXT NOT NULL UNIQUE, digest TEXT NOT NULL, request TEXT NOT NULL,
            state TEXT NOT NULL, submitted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (engine, submission_key)
        )"""
        )
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                "temporal:localhost:7233/default",
                "dagster:run:old",
                "dw-old",
                "digest",
                '{"workflow":"dagster.pushdown.v1"}',
                "succeeded",
                1,
            ),
        )
    report = binding_status(database, "temporal:localhost:7233/default")
    assert report["unapplied_terminal"] == 1
    assert report["details"][0]["dagster_applied"] is False
    assert report["details"][0]["state"] == "succeeded"
    with database.transaction() as tx:
        columns = {row[1] for row in tx.execute("PRAGMA table_info(workflow_bindings)").fetchall()}
    assert "dagster_applied" not in columns
    assert installed_version(database, "dagster_workflow_engines.bindings") is None


def test_status_reads_unupgraded_database_without_ddl(durable_db):
    create_baseline(durable_db)
    with durable_db.transaction() as tx:
        tx.execute(
            """INSERT INTO workflow_bindings
            (engine, submission_key, execution_id, digest, request, state, submitted)
            VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                "dbos:local",
                "dagster:run:baseline",
                "dw-baseline",
                "digest",
                '{"workflow":"dagster.pushdown.v1"}',
                "succeeded",
                1,
            ),
        )
    report = binding_status(durable_db, "dbos:local")
    assert report["details"][0]["dagster_applied"] is False
    assert report["unapplied_terminal"] == 1
    columns = _columns(durable_db)
    assert "dagster_applied" not in columns
    assert installed_version(durable_db, "dagster_workflow_engines.bindings") is None


def _columns(database) -> set[str]:
    with database.transaction() as tx:
        if database.postgres:
            rows = tx.execute(
                """SELECT column_name FROM information_schema.columns
                WHERE table_schema=current_schema() AND table_name='workflow_bindings'"""
            ).fetchall()
            return {row[0] for row in rows}
        rows = tx.execute("PRAGMA table_info(workflow_bindings)").fetchall()
    return {row[1] for row in rows}
