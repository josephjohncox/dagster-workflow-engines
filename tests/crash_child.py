"""Child process stopped at one durable boundary."""

import json
import os
import sys
from pathlib import Path

import pyarrow as pa
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.faults import install_fault_hook
from workflow_ipc.flight import Receipt
from workflow_ipc.mailbox import Mailbox, dispatch_one
from workflow_ipc.messages import Envelope

from tests.crashlib import barrier


def _hook(name: str) -> None:
    barrier(os.environ["CRASH_BARRIER_DIR"], name)


def main() -> None:
    mode = sys.argv[1]
    install_fault_hook(os.environ["CRASH_FAULT"], _hook)
    if mode == "artifact":
        store = LocalArtifactStore(os.environ["CRASH_ARTIFACT_ROOT"])
        reference = store.write_table(pa.table({"value": [1]}))
        Path(os.environ["CRASH_PUBLISHED"]).write_text(json.dumps(reference.to_dict()))
        return
    if mode == "checkpoint":
        from datafusion_workflows.runner import DataFusionRunner, Query

        counter = os.environ["CRASH_COUNTER"]

        def count(_name: str) -> None:
            path = Path(counter)
            current = int(path.read_text()) if path.exists() else 0
            path.write_text(str(current + 1))

        install_fault_hook("before_stage_compute", count)
        runner = DataFusionRunner(
            Database(os.environ["CRASH_DATABASE_URL"]),
            LocalArtifactStore(os.environ["CRASH_ARTIFACT_ROOT"]),
        )
        reference = runner.run(
            os.environ.get("CRASH_SUBMISSION_KEY", "stage"),
            Query.sql("select cast(7 as bigint) as answer"),
        )
        Path(os.environ["CRASH_PUBLISHED"]).write_text(json.dumps(reference.to_dict()))
        return
    if mode == "inbox":
        box = Mailbox(Database(os.environ["CRASH_DATABASE_URL"]), os.environ["CRASH_MAILBOX"])
        box.put(Envelope.json("signal", "caller", {"n": 1}))
        return
    if mode == "claim":
        box = Mailbox(Database(os.environ["CRASH_DATABASE_URL"]), os.environ["CRASH_MAILBOX"])
        box.put(Envelope.json("signal", "caller", {"n": 1}))
        delivery = box.claim(lease_seconds=float(os.environ["CRASH_LEASE_SECONDS"]))
        assert delivery is not None
        box.ack(delivery)
        return
    if mode == "outbox":
        database = Database(os.environ["CRASH_DATABASE_URL"])
        outbox = Mailbox(database, os.environ["CRASH_OUTBOX"])
        inbox = Mailbox(database, os.environ["CRASH_INBOX"])
        message = Envelope.json("signal", "caller", {"n": 1})
        outbox.put(message)

        def send(item):
            inbox.put(item)
            return Receipt(item.message_id, True)

        dispatch_one(outbox, send, lease_seconds=float(os.environ.get("CRASH_LEASE_SECONDS", "60")))
        return
    if mode == "submit":
        from dataclasses import asdict

        from dagster import DagsterInstance
        from dagster_workflow_engines.adapters import coordinator_from_config
        from dagster_workflow_engines.core import Submission
        from dagster_workflow_engines.runtime import prepare_job, run_request

        from examples.jobs import static_job

        config = json.loads(os.environ["CRASH_CONFIG"])
        Path(os.environ["CRASH_HOME"]).mkdir(parents=True, exist_ok=True)
        with DagsterInstance.local_temp(os.environ["CRASH_HOME"]) as instance:
            run = prepare_job(instance, static_job)
            request = run_request(instance, run.run_id)
            submission = Submission("dagster.pushdown.v1", request, config["queue"])
            key = "dagster:run:" + run.run_id
            Path(os.environ["CRASH_INTENT"]).write_text(
                json.dumps(
                    {
                        "key": key,
                        "request": request,
                        "submission": asdict(submission),
                    }
                )
            )
            coordinator_from_config(config).submit(key, submission)
        return
    raise SystemExit(f"unknown mode {mode}")


if __name__ == "__main__":
    main()
