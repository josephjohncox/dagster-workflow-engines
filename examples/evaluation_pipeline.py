"""Summarize fixture scores with a local, checkpointed SQL and Substrait pipeline."""

import argparse
import json
import os
from contextlib import suppress
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
from datafusion import SessionContext
from datafusion.substrait import Serde
from datafusion_workflows.runner import ENGINE_VERSION, DataFusionRunner, Query, Stage, run_pipeline
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.messages import fingerprint

from examples.evaluation_fixture import CASES, passes

NORMALIZE_SQL = "select cast(passed as bigint) as pass_flag from scores"
REPORT_SQL = (
    "select count(*) as cases, sum(pass_flag) as passed, sum(1 - pass_flag) as failed from outcomes"
)
REPORT_INPUT_SCHEMA = pa.schema([("pass_flag", pa.int64())])


def compile_report_plan() -> bytes:
    # The plan needs the name and schema, not any of the data it will read.
    context = SessionContext()
    context.register_record_batches(
        "outcomes", [[pa.RecordBatch.from_pylist([], schema=REPORT_INPUT_SCHEMA)]]
    )
    return Serde.serialize_bytes(REPORT_SQL, context)


def report_query(state_dir: Path) -> Query:
    # Equivalent SQL need not serialize to the same plan bytes. Retry the bytes
    # we submitted, rather than asking the planner for a new representation.
    plan_key = fingerprint([ENGINE_VERSION, REPORT_SQL, str(REPORT_INPUT_SCHEMA)])
    plan_path = state_dir / f"report-{plan_key}.substrait"
    if not plan_path.exists():
        with NamedTemporaryFile(dir=state_dir) as pending:
            pending.write(compile_report_plan())
            pending.flush()
            os.fsync(pending.fileno())
            with suppress(FileExistsError):
                os.link(pending.name, plan_path)
    return Query.substrait(plan_path.read_bytes())


def evaluate_pipeline(state_dir: Path, key: str) -> tuple[ArtifactRef, dict[str, int]]:
    state_dir = state_dir.resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    runner = DataFusionRunner(
        Database(f"sqlite:///{state_dir / 'checkpoints.db'}"),
        LocalArtifactStore(state_dir / "artifacts"),
    )
    source = runner.artifacts.write_table(
        pa.table({"case_id": list(CASES), "passed": [passes(case_id) for case_id in CASES]})
    )
    results = run_pipeline(
        runner,
        key,
        [
            Stage("normalized", Query.sql(NORMALIZE_SQL), {"scores": source}),
            Stage("report", report_query(state_dir), {"outcomes": "normalized"}),
        ],
    )
    report = results["report"]
    return report, runner.artifacts.read_table(report).to_pylist()[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", required=True, help="Pipeline submission key reused on retry")
    parser.add_argument("--state-dir", type=Path, default=Path(".state/evaluation-pipeline"))
    args = parser.parse_args()
    report, summary = evaluate_pipeline(args.state_dir, args.key)
    print(json.dumps({"summary": summary, "report": report.to_dict()}, sort_keys=True))


if __name__ == "__main__":
    main()
