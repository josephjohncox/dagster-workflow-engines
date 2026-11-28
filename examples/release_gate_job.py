"""Materialize both versions' per-case scores from mapped Dagster steps."""

import os
from collections.abc import Iterator

import pyarrow as pa
from dagster import DynamicOut, DynamicOutput, MetadataValue, OpExecutionContext, job, op
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database

from examples.evaluation_fixture import CASES, passes

# The candidate fixes support but breaks refunds. The aggregate is unchanged.
CANDIDATE_ANSWERS = {
    "refund": "Ask for a refund within ten days.",
    "support": "Please email support.",
}


def gate_artifacts() -> LocalArtifactStore:
    return LocalArtifactStore(
        os.environ["DATAFUSION_ARTIFACT_ROOT"],
        database=Database(os.environ["DATAFUSION_DATABASE_URL"]),
    )


@op(out=DynamicOut(str))
def release_cases() -> Iterator[DynamicOutput[str]]:
    for case_id in CASES:
        yield DynamicOutput(case_id, mapping_key=case_id)


@op
def compare_answers(context: OpExecutionContext, case_id: str) -> dict:
    fixture = CASES[case_id]
    candidate = CANDIDATE_ANSWERS.get(case_id, fixture.answer)
    row = {
        "case_id": case_id,
        "baseline_passed": passes(case_id),
        "candidate_passed": fixture.required_phrase.casefold() in candidate.casefold(),
    }
    context.add_output_metadata(row)
    return row


@op
def publish_scores(context: OpExecutionContext, comparisons: list[dict]) -> dict:
    rows = sorted(comparisons, key=lambda row: row["case_id"])
    artifact = gate_artifacts().write_table(pa.Table.from_pylist(rows))
    reference = artifact.to_dict()
    context.add_output_metadata({"score_artifact": MetadataValue.json(reference)})
    return reference


@job
def release_gate_job():
    publish_scores(release_cases().map(compare_answers).collect())
