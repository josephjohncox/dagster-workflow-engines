"""Local worker, reconciliation, and redacted status commands.

Run with python -m dagster_workflow_engines.
"""

import argparse
import asyncio
import importlib
import json
import logging
import os
import sys
import time
from pathlib import Path

from workflow_ipc.database import Database

from dagster_workflow_engines.adapters import coordinator_from_config, engine_identity_from_config
from dagster_workflow_engines.observability import binding_status, health_report, redact
from dagster_workflow_engines.reconcile import reconcile_runs

logger = logging.getLogger(__name__)


def configuration(backend: str, queue: str) -> dict:
    return {
        "backend": backend,
        "queue": queue,
        "database_url": os.getenv("WORKFLOW_DATABASE_URL", "sqlite:///.state/bindings.db"),
        "address": os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
        "namespace": os.getenv("TEMPORAL_NAMESPACE", "default"),
        "dbos_database_url": os.getenv("DBOS_DATABASE_URL", ""),
        "deployment": os.getenv("WORKFLOW_DEPLOYMENT", "local"),
        "temporal_tls": os.getenv("TEMPORAL_TLS", ""),
        "temporal_tls_ca_path": os.getenv("TEMPORAL_TLS_CA_PATH", ""),
        "temporal_tls_cert_path": os.getenv("TEMPORAL_TLS_CERT_PATH", ""),
        "temporal_tls_key_path": os.getenv("TEMPORAL_TLS_KEY_PATH", ""),
        "temporal_tls_domain": os.getenv("TEMPORAL_TLS_DOMAIN", ""),
        "temporal_tls_server_name": os.getenv("TEMPORAL_TLS_SERVER_NAME", ""),
        "temporal_api_key": os.getenv("TEMPORAL_API_KEY", ""),
        "temporal_allow_insecure": os.getenv("TEMPORAL_ALLOW_INSECURE", ""),
        "dbos_sslmode": os.getenv("DBOS_SSLMODE", ""),
        "dbos_sslrootcert": os.getenv("DBOS_SSLROOTCERT", ""),
        "dbos_sslcert": os.getenv("DBOS_SSLCERT", ""),
        "dbos_sslkey": os.getenv("DBOS_SSLKEY", ""),
        "dbos_control_queue": os.getenv("DBOS_CONTROL_QUEUE", ""),
        "dbos_compute_concurrency": os.getenv("DBOS_COMPUTE_CONCURRENCY", ""),
        "dbos_control_concurrency": os.getenv("DBOS_CONTROL_CONCURRENCY", ""),
        "dbos_max_executor_threads": os.getenv("DBOS_MAX_EXECUTOR_THREADS", ""),
    }


def make_ingress(module: str | None, config: dict):
    if not module:
        return None
    from dagster import DagsterInstance
    from workflow_ipc.database import Database

    from dagster_workflow_engines.triggers import DagsterIngress

    targets = importlib.import_module(module).TARGETS
    return DagsterIngress(
        DagsterInstance.get(),
        Database(config["database_url"]),
        targets,
        deployment=config["deployment"],
    )


def _secrets(config: dict) -> tuple[str, ...]:
    found = []
    for name, value in config.items():
        if not value or not isinstance(value, str):
            continue
        if any(part in name for part in ("url", "key", "password", "secret", "cert")):
            found.append(value)
    return tuple(found)


def _emit(report: dict) -> None:
    sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")


def status_command(config: dict) -> int:
    """Print local binding status. Does not open an engine client."""
    report = binding_status(Database(config["database_url"]), engine_identity_from_config(config))
    if config["backend"] == "dbos":
        from dagster_workflow_engines.dbos import queue_policy_from_mapping

        report["dbos"] = queue_policy_from_mapping(config).public_dict()
    _emit(report)
    return 0


def health_command(config: dict) -> int:
    """Contact the engine and check bindings one at a time."""
    secrets = _secrets(config)
    try:
        coordinator = coordinator_from_config(config)
    except Exception as exc:
        _emit(
            {
                "ok": False,
                "engine_reachable": False,
                "identity": engine_identity_from_config(config),
                "error": type(exc).__name__,
                "message": redact(str(exc), secrets),
            }
        )
        return 1
    try:
        report = health_report(coordinator, secrets=secrets)
    finally:
        coordinator.close()
    _emit(report)
    return 0 if report["ok"] else 1


def reconcile_once(coordinator, ingress=None) -> None:
    reconcile_runs(coordinator)
    if ingress is not None:
        ingress.reconcile_cancellations(coordinator.engine.status)


async def temporal_worker(config: dict, ingress, datafusion: bool):
    from dagster_workflow_engines.temporal_worker import serve

    coordinator = await asyncio.to_thread(coordinator_from_config, config)

    async def recovery():
        while True:
            try:
                await asyncio.to_thread(reconcile_once, coordinator, ingress)
            except Exception:
                logger.exception("Reconciliation failed; retrying in five seconds")
            await asyncio.sleep(5)

    task = asyncio.create_task(recovery())
    try:
        client = await _connect_temporal(config)
        await serve(client, config["queue"], ingress=ingress, datafusion=datafusion)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        coordinator.close()


async def _connect_temporal(config: dict):
    from temporalio.client import Client

    from dagster_workflow_engines.temporal_security import (
        redact_connection_error,
        security_from_mapping,
        temporal_connect_kwargs,
    )

    security = security_from_mapping(config)
    try:
        return await Client.connect(
            config["address"],
            namespace=config["namespace"],
            **temporal_connect_kwargs(config["address"], security),
        )
    except Exception as exc:
        sanitized = redact_connection_error(exc, security)
        if sanitized is not exc:
            raise sanitized from None
        raise


def dbos_worker(config: dict, ingress, datafusion: bool):
    from dbos import DBOS

    from dagster_workflow_engines import dbos_worker as registered
    from dagster_workflow_engines.dbos import (
        apply_executor_admission,
        apply_postgres_ssl,
        postgres_ssl_options,
        queue_policy_from_mapping,
        register_dbos_queues,
    )
    from dagster_workflow_engines.dbos_triggers import configure_ingress

    assert registered.dagster_pushdown is not None
    configure_ingress(ingress)
    if datafusion:
        importlib.import_module("datafusion_workflows.dbos")
    policy = queue_policy_from_mapping(config)
    apply_executor_admission(policy)
    DBOS(
        config={
            "name": "dagster-workflow-engines",
            "system_database_url": apply_postgres_ssl(
                config["dbos_database_url"], postgres_ssl_options(config)
            ),
            "enable_otlp": False,
            "max_executor_threads": policy.max_executor_threads,
        }
    )
    DBOS.launch()
    register_dbos_queues(policy)
    coordinator = coordinator_from_config(config)
    try:
        while True:
            try:
                reconcile_once(coordinator, ingress)
            except Exception:
                logger.exception("Reconciliation failed; retrying in five seconds")
            time.sleep(5)
    finally:
        coordinator.close()
        DBOS.destroy(workflow_completion_timeout_sec=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["worker", "reconcile", "status", "health"])
    parser.add_argument("--backend", choices=["temporal", "dbos"], required=True)
    parser.add_argument("--queue", default="dagster")
    parser.add_argument(
        "--targets-module", help="Trusted module exporting an allowlisted TARGETS map"
    )
    parser.add_argument("--datafusion", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    Path(".state").mkdir(exist_ok=True)
    config = configuration(args.backend, args.queue)
    ingress = make_ingress(args.targets_module, config)
    try:
        if args.command == "status":
            return status_command(config)
        if args.command == "health":
            return health_command(config)
        if args.command == "reconcile":
            coordinator = coordinator_from_config(config)
            try:
                reconcile_once(coordinator, ingress)
            finally:
                coordinator.close()
        elif args.backend == "temporal":
            asyncio.run(temporal_worker(config, ingress, args.datafusion))
        else:
            dbos_worker(config, ingress, args.datafusion)
    finally:
        if ingress is not None:
            ingress.instance.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
