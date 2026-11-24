"""External Temporal or DBOS worker process used by restart tests."""

import asyncio
import os

from workflow_ipc.faults import install_fault_hook

from tests.crashlib import barrier, publish


def _install_fault() -> None:
    fault = os.environ.get("RESTART_FAULT")
    if not fault:
        return
    directory = os.environ["RESTART_BARRIER_DIR"]

    def hook(name: str, fault: str = fault, directory: str = directory) -> None:
        if name == fault:
            barrier(directory, fault)

    install_fault_hook(fault, hook)


def main() -> None:
    _install_fault()
    backend = os.environ["RESTART_BACKEND"]
    queue = os.environ["RESTART_QUEUE"]
    if backend == "temporal":
        from dagster_workflow_engines.temporal_worker import serve
        from temporalio.client import Client

        asyncio.run(serve_temporal(Client, serve, queue))
        return
    from dagster_workflow_engines import dbos_worker as registered
    from dbos import DBOS

    assert registered.dagster_pushdown is not None
    # An explicit version is only the incompatible-replay probe. Otherwise DBOS
    # hashes the source with the application name, so shared databases do not
    # collide and a restarted process of the same application can recover.
    if version := os.environ.get("RESTART_APP_VERSION"):
        DBOS(
            config={
                "name": os.environ["RESTART_APP_NAME"],
                "system_database_url": os.environ["RESTART_DBOS_URL"],
                "enable_otlp": False,
                "application_version": version,
            }
        )
    else:
        DBOS(
            config={
                "name": os.environ["RESTART_APP_NAME"],
                "system_database_url": os.environ["RESTART_DBOS_URL"],
                "enable_otlp": False,
            }
        )
    DBOS.launch()
    DBOS.register_queue(queue, global_concurrency=4, worker_concurrency=4)
    publish(os.environ["RESTART_BARRIER_DIR"], "worker-ready")
    import threading

    threading.Event().wait()


async def serve_temporal(client_cls, serve, queue: str) -> None:
    client = await client_cls.connect(os.environ["RESTART_ADDRESS"])
    publish(os.environ["RESTART_BARRIER_DIR"], "worker-ready")
    await serve(client, queue, datafusion=True)


if __name__ == "__main__":
    main()
