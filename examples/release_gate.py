"""Run a Dagster evaluation and a DataFusion release check through one engine."""

import argparse
import json
from pathlib import Path

from dagster import DagsterInstance, JsonMetadataValue
from dagster_workflow_engines.__main__ import configuration
from dagster_workflow_engines.adapters import coordinator_from_config
from dagster_workflow_engines.core import Coordinator, Submission
from datafusion_workflows.runner import Query
from workflow_ipc.artifacts import ArtifactRef

from examples.release_gate_job import (
    DEFAULT_CASES,
    gate_artifacts,
    read_verdicts,
    release_run_config,
)

GATE_SQL = """
with totals as (
    select count(*) as cases,
           sum(cast(baseline_passed as bigint)) as baseline_passed,
           sum(cast(candidate_passed as bigint)) as candidate_passed,
           sum(cast(regressed as bigint)) as regressions,
           sum(case when regressed and critical then 1 else 0 end) as critical_regressions
    from scores
)
select *, case when cases > 0 and candidate_passed >= baseline_passed and critical_regressions = 0
               then 'PASS' else 'HOLD' end as decision
from totals
"""


def score_reference(instance: DagsterInstance, run_id: str) -> ArtifactRef:
    """Recover the artifact reference from the original run's persisted output event."""
    for entry in reversed(instance.all_logs(run_id)):
        event = entry.dagster_event
        if event and event.event_type_value == "STEP_OUTPUT" and event.step_key == "publish_scores":
            value = event.step_output_data.metadata.get("score_artifact")
            if isinstance(value, JsonMetadataValue) and isinstance(value.data, dict):
                return ArtifactRef.from_dict(value.data)
    raise RuntimeError(f"Evaluation run {run_id} did not publish a score artifact")


def release_check(
    coordinator: Coordinator, key: str, *, evaluate_only: bool, cases: Path = DEFAULT_CASES
) -> dict[str, object]:
    if not key:
        raise ValueError("A stable release check key is required")
    verdicts = read_verdicts(cases)
    snapshot = gate_artifacts().write_table(verdicts)
    evaluation_key = f"example:release-gate:evaluate:{key}"
    evaluation = coordinator.submit(
        evaluation_key,
        Submission(
            "dagster.trigger.v1",
            {
                "target": "release_gate",
                "submission_key": evaluation_key,
                "wait": True,
                "config": release_run_config(snapshot),
            },
        ),
    )
    result = coordinator.wait(evaluation, timeout=150, interval=0.5)
    if not isinstance(result, dict) or result.get("status") != "SUCCESS":
        raise RuntimeError("The evaluation workflow did not return a successful run")
    run_id = result.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        raise RuntimeError("The evaluation workflow did not return a run ID")
    with DagsterInstance.get() as instance:
        scores = score_reference(instance, run_id)

    output: dict[str, object] = {
        "release_key": key,
        "dagster_run_id": run_id,
        "score_artifact": scores.to_dict(),
    }
    if evaluate_only:
        return output

    report_key = f"example:release-gate:report:{key}"
    report = coordinator.submit(
        report_key,
        Submission(
            "datafusion.stage.v1",
            {
                "submission_key": report_key,
                "query": Query.sql(GATE_SQL).to_dict(),
                "inputs": {"scores": scores.to_dict()},
            },
        ),
    )
    body = coordinator.wait(report, timeout=90, interval=0.5)
    if not isinstance(body, dict):
        raise RuntimeError("The report workflow did not return an artifact reference")
    artifact = ArtifactRef.from_dict(body)
    output["report_artifact"] = artifact.to_dict()
    output["summary"] = gate_artifacts().read_table(artifact).to_pylist()[0]
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["temporal", "dbos"], required=True)
    parser.add_argument("--key", required=True, help="Release check ID reused on retry")
    parser.add_argument("--cases", type=Path, default=DEFAULT_CASES, help="JSONL verdict export")
    parser.add_argument("--evaluate-only", action="store_true", help="Stop at the artifact handoff")
    parser.add_argument("--output", type=Path, help="Also write the JSON result to this path")
    args = parser.parse_args()
    coordinator = coordinator_from_config(configuration(args.backend, "dagster"))
    try:
        result = release_check(
            coordinator, args.key, evaluate_only=args.evaluate_only, cases=args.cases
        )
        body = json.dumps(result, sort_keys=True)
        if args.output is not None:
            args.output.write_text(body + "\n", encoding="utf-8")
        print(body)
    finally:
        coordinator.close()


if __name__ == "__main__":
    main()
