"""Submit examples to an already-running local worker."""

import argparse
import json
from dataclasses import asdict
from uuid import NAMESPACE_URL, uuid5

from dagster import DagsterInstance
from dagster_workflow_engines.__main__ import configuration
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Submission
from dagster_workflow_engines.runtime import prepare_job, run_request

from examples.jobs import dynamic_job, static_job


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("direction", choices=["pushdown", "trigger", "datafusion"])
    parser.add_argument("--backend", choices=["temporal", "dbos"], required=True)
    parser.add_argument("--key", required=True, help="Stable caller key; reuse on retry")
    parser.add_argument("--dynamic", action="store_true")
    parser.add_argument("--substrait", action="store_true")
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--cancel-on-parent", action="store_true")
    args = parser.parse_args()
    coordinator = coordinator_from_config(configuration(args.backend, "dagster"))
    try:
        key = f"example:{args.direction}:{args.key}"
        if args.direction == "pushdown":
            with DagsterInstance.get() as instance:
                run_id = str(uuid5(NAMESPACE_URL, coordinator.engine.identity + ":" + key))
                run = instance.get_run_by_id(run_id)
                factory = dynamic_job if args.dynamic else static_job
                if run is None:
                    run = prepare_job(instance, factory, run_id=run_id)
                if run.job_name != factory.name:
                    raise ValueError("Example key already belongs to a different job")
                submission = Submission("dagster.pushdown.v1", run_request(instance, run.run_id))
                key = f"dagster:run:{run.run_id}"
        elif args.direction == "trigger":
            submission = Submission(
                "dagster.trigger.v1",
                {
                    "submission_key": args.key,
                    "target": "dynamic" if args.dynamic else "static",
                    "wait": args.wait,
                    "cancel_on_parent": args.cancel_on_parent,
                },
            )
        else:
            from datafusion import SessionContext
            from datafusion.substrait import Serde
            from datafusion_workflows.runner import Query

            sql = "select cast(42 as bigint) as answer"
            query = (
                Query.substrait(Serde.serialize_bytes(sql, SessionContext()))
                if args.substrait
                else Query.sql(sql)
            )
            submission = Submission(
                "datafusion.stage.v1",
                {
                    "submission_key": args.key,
                    "query": asdict(query),
                },
            )
        execution = coordinator.submit(key, submission)
        print(json.dumps(asdict(execution)))
        if args.wait:
            print(json.dumps(coordinator.wait(execution), default=str))
    finally:
        coordinator.close()


if __name__ == "__main__":
    main()
