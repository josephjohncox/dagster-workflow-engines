"""Control versus compute routing. These checks do not start DBOS."""

import json
import os
import subprocess
import sys

import pytest
from dagster_workflow_engines.dbos import (
    DBOSQueuePolicy,
    apply_executor_admission,
    queue_policy_from_mapping,
)
from dagster_workflow_engines.runtime import blocking_pool_waiters, set_blocking_pool_waiters


def test_default_policy_splits_trigger_from_compute_and_honors_foreign_queues():
    policy = queue_policy_from_mapping({"queue": "dagster"})
    assert policy.compute_queue == "dagster"
    assert policy.control_queue == "dagster__control"
    assert policy.compute_concurrency == 16
    assert policy.control_concurrency == 16
    assert policy.max_executor_threads == 16
    assert policy.routed_queue("dagster.trigger.v1", "dagster") == "dagster__control"
    assert policy.routed_queue("dagster.pushdown.v1", "dagster") == "dagster"
    assert policy.routed_queue("dagster.step.v1", "dagster__control") == "dagster"
    assert policy.routed_queue("datafusion.stage.v1", "dagster") == "dagster"
    assert policy.routed_queue("existing-workflow", "dagster") == "dagster"
    assert policy.routed_queue("dagster.trigger.v1", "orders") == "orders"
    assert policy.routed_queue("dagster.pushdown.v1", "orders") == "orders"
    public = policy.public_dict()
    assert "sqlite" not in str(public)
    assert "password" not in str(public).lower()
    assert public["explicit_foreign_queue"] == "honored"


def test_policy_overrides_must_keep_the_queues_distinct(monkeypatch):
    monkeypatch.setenv("DBOS_CONTROL_QUEUE", "waits")
    monkeypatch.setenv("DBOS_CONTROL_CONCURRENCY", "2")
    monkeypatch.setenv("DBOS_COMPUTE_CONCURRENCY", "4")
    monkeypatch.setenv("DBOS_MAX_EXECUTOR_THREADS", "8")
    policy = queue_policy_from_mapping({"queue": "jobs"})
    assert policy.control_queue == "waits"
    assert policy.control_concurrency == 2
    assert policy.compute_concurrency == 4
    assert policy.max_executor_threads == 8
    assert policy.routed_queue("dagster.trigger.v1", "jobs") == "waits"
    with pytest.raises(ValueError, match="must be different"):
        queue_policy_from_mapping({"queue": "jobs", "dbos_control_queue": "jobs"})
    with pytest.raises(ValueError, match="positive integer"):
        queue_policy_from_mapping({"queue": "jobs", "dbos_max_executor_threads": "0"})


def test_mapping_values_win_over_the_environment(monkeypatch):
    monkeypatch.setenv("DBOS_CONTROL_QUEUE", "from-env")
    monkeypatch.setenv("DBOS_COMPUTE_CONCURRENCY", "9")
    policy = queue_policy_from_mapping(
        {
            "queue": "jobs",
            "dbos_control_queue": "from-config",
            "dbos_compute_concurrency": "3",
        }
    )
    assert policy.control_queue == "from-config"
    assert policy.compute_concurrency == 3
    assert isinstance(policy, DBOSQueuePolicy)


def test_executor_admission_tracks_the_configured_thread_budget():
    previous = blocking_pool_waiters()
    try:
        default = queue_policy_from_mapping({"queue": "jobs"})
        assert apply_executor_admission(default) == default.max_executor_threads - 1
        assert blocking_pool_waiters() == default.max_executor_threads - 1
        smallest = queue_policy_from_mapping({"queue": "jobs", "dbos_max_executor_threads": "1"})
        assert apply_executor_admission(smallest) == 0
        assert blocking_pool_waiters() == 0
    finally:
        set_blocking_pool_waiters(previous)


def test_status_cli_prints_dbos_bounds_without_the_database_url(tmp_path):
    password = "hidden-dbos-password"
    env = os.environ.copy()
    env["WORKFLOW_DATABASE_URL"] = f"sqlite:///{tmp_path}/bindings.db"
    env["DBOS_DATABASE_URL"] = f"postgresql://app:{password}@db.example:5432/workflows"
    env["DBOS_SSLROOTCERT"] = "/tmp/secret-root.crt"
    env["DBOS_CONTROL_CONCURRENCY"] = "2"
    env["DBOS_MAX_EXECUTOR_THREADS"] = "8"
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "dagster_workflow_engines",
            "status",
            "--backend",
            "dbos",
            "--queue",
            "jobs",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    assert completed.returncode == 0, completed.stderr
    assert password not in completed.stdout
    assert "postgresql://" not in completed.stdout
    assert "secret-root.crt" not in completed.stdout
    report = json.loads(completed.stdout)
    assert report["dbos"]["compute_queue"] == "jobs"
    assert report["dbos"]["control_queue"] == "jobs__control"
    assert report["dbos"]["control_concurrency"] == 2
    assert report["dbos"]["max_executor_threads"] == 8
    assert report["schema_version"] is None
