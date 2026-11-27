"""Submit an allowlisted evaluation job from an application tool call."""

import argparse
import json

from dagster_workflow_engines.__main__ import configuration
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Coordinator, Submission


def request_evaluation(
    coordinator: Coordinator, tool_call_id: str, *, wait_for_run: bool = True
) -> object:
    """Use an application-owned call ID, and reuse it on a retry of the same call."""
    if not tool_call_id:
        raise ValueError("A stable tool call ID is required")
    key = f"example:agent:evaluate:{tool_call_id}"
    execution = coordinator.submit(
        key,
        Submission(
            "dagster.trigger.v1",
            {"target": "evaluate", "submission_key": key, "wait": wait_for_run},
        ),
    )
    # In both modes wait for the wrapper's result, not necessarily the Dagster run.
    # This blocking client belongs outside replayed workflow code.
    return coordinator.wait(execution, timeout=120, interval=0.5)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["temporal", "dbos"], required=True)
    parser.add_argument("--call-id", required=True, help="Application ID reused on retry")
    parser.add_argument("--launch-only", action="store_true", help="Return the Dagster run ID")
    args = parser.parse_args()
    coordinator = coordinator_from_config(configuration(args.backend, "dagster"))
    try:
        print(
            json.dumps(
                request_evaluation(coordinator, args.call_id, wait_for_run=not args.launch_only),
                sort_keys=True,
            )
        )
    finally:
        coordinator.close()


if __name__ == "__main__":
    main()
