"""Read saved evaluation verdicts, compare cases, and write an Arrow report input."""

import json
import os
import re
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
from dagster import DynamicOut, DynamicOutput, MetadataValue, OpExecutionContext, job, op
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.database import Database

DEFAULT_CASES = Path(__file__).parent / "fixtures" / "support-release.jsonl"
CASE_SCHEMA = pa.schema(
    [
        ("case_id", pa.string()),
        ("suite", pa.string()),
        ("critical", pa.bool_()),
        ("baseline_passed", pa.bool_()),
        ("candidate_passed", pa.bool_()),
    ]
)


def read_verdicts(path: Path) -> pa.Table:
    """Validate and sort the JSON Lines export before putting it in the artifact store."""
    rows = {}
    fields = set(CASE_SCHEMA.names)
    flags = ("critical", "baseline_passed", "candidate_passed")
    with path.open(encoding="utf-8") as source:
        for number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"{path}:{number}: invalid JSON") from error
            if not isinstance(row, dict) or set(row) != fields:
                raise ValueError(f"{path}:{number}: expected exactly {', '.join(sorted(fields))}")
            name = row["case_id"]
            if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_]+", name):
                raise ValueError(
                    f"{path}:{number}: case_id must use letters, digits or underscores"
                )
            if name in rows:
                raise ValueError(f"{path}:{number}: duplicate case_id {name}")
            if not isinstance(row["suite"], str) or not row["suite"].strip():
                raise ValueError(f"{path}:{number}: suite must be a nonempty string")
            if any(not isinstance(row[field], bool) for field in flags):
                raise ValueError(f"{path}:{number}: critical and verdict fields must be booleans")
            rows[name] = row
    if not rows:
        raise ValueError(f"{path}: no evaluation verdicts")
    return pa.Table.from_pylist([rows[name] for name in sorted(rows)], schema=CASE_SCHEMA)


def release_run_config(verdicts: ArtifactRef) -> dict[str, object]:
    return {"ops": {"release_cases": {"config": verdicts.to_dict()}}}


def gate_artifacts() -> LocalArtifactStore:
    return LocalArtifactStore(
        os.environ["DATAFUSION_ARTIFACT_ROOT"],
        database=Database(os.environ["DATAFUSION_DATABASE_URL"]),
    )


@op(out=DynamicOut(dict), config_schema={"uri": str, "sha256": str, "format": str})
def release_cases(context: OpExecutionContext) -> Iterator[DynamicOutput[dict]]:
    verdicts = ArtifactRef.from_dict(context.op_config)
    for row in gate_artifacts().read_table(verdicts).to_pylist():
        yield DynamicOutput(row, mapping_key=row["case_id"])


@op
def compare_verdicts(context: OpExecutionContext, verdict: dict) -> dict:
    row = {**verdict, "regressed": verdict["baseline_passed"] and not verdict["candidate_passed"]}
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
    publish_scores(release_cases().map(compare_verdicts).collect())
