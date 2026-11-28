"""Keep the release report and lost-receipt walkthrough tied to real behavior."""

import json

import pytest
from dagster import DagsterInstance
from datafusion_workflows.runner import DataFusionRunner, Query

from examples.lost_receipt import demonstrate, report_notice
from examples.release_gate import GATE_SQL, score_reference
from examples.release_gate_job import (
    DEFAULT_CASES,
    gate_artifacts,
    read_verdicts,
    release_gate_job,
    release_run_config,
)


def test_critical_regression_blocks_release_even_when_total_improves(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAFUSION_DATABASE_URL", f"sqlite:///{tmp_path}/stage.db")
    monkeypatch.setenv("DATAFUSION_ARTIFACT_ROOT", str(tmp_path / "artifacts"))
    artifacts = gate_artifacts()
    snapshot = artifacts.write_table(read_verdicts(DEFAULT_CASES))
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        result = release_gate_job.execute_in_process(
            instance=instance, run_config=release_run_config(snapshot)
        )
        assert result.success
        scores = score_reference(instance, result.run_id)

    assert artifacts.database is not None
    runner = DataFusionRunner(artifacts.database, artifacts)
    reference = runner.run("report", Query.sql(GATE_SQL), {"scores": scores})
    assert runner.run("report", Query.sql(GATE_SQL), {"scores": scores}) == reference
    (summary,) = artifacts.read_table(reference).to_pylist()
    assert summary == {
        "cases": 12,
        "baseline_passed": 8,
        "candidate_passed": 10,
        "regressions": 1,
        "critical_regressions": 1,
        "decision": "HOLD",
    }
    notice = report_notice(
        {
            "release_key": "support-rc7",
            "dagster_run_id": result.run_id,
            "report_artifact": reference.to_dict(),
            "summary": summary,
        }
    )
    received = demonstrate(tmp_path, notice)
    assert received["receiver_deliveries"] == 1
    assert received["payload"] == {
        "release_key": "support-rc7",
        "dagster_run_id": result.run_id,
        "decision": "HOLD",
        "report_artifact": reference.to_dict(),
    }


@pytest.mark.parametrize(
    ("changes", "repeat", "error"),
    [
        ({"case_id": "refund/window"}, False, "case_id must use"),
        ({"candidate_passed": "false"}, False, "must be booleans"),
        ({}, True, "duplicate case_id"),
    ],
)
def test_invalid_verdict_file_is_rejected(tmp_path, changes, repeat, error):
    row = {
        "case_id": "refund_window",
        "suite": "refunds",
        "critical": True,
        "baseline_passed": True,
        "candidate_passed": False,
    } | changes
    source = tmp_path / "cases.jsonl"
    line = json.dumps(row) + "\n"
    source.write_text(line * (2 if repeat else 1), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        read_verdicts(source)


def test_verdict_order_does_not_change_the_snapshot(tmp_path):
    reordered = tmp_path / "reordered.jsonl"
    lines = DEFAULT_CASES.read_text(encoding="utf-8").splitlines()
    reordered.write_text("\n".join(reversed(lines)) + "\n", encoding="utf-8")
    assert read_verdicts(reordered).equals(read_verdicts(DEFAULT_CASES))


def test_flight_receipt_loss_reopens_and_delivers_one_message(tmp_path):
    assert demonstrate(tmp_path) == {
        "message_id": "release-42/report",
        "flight_sends": 2,
        "receiver_deliveries": 1,
        "sender_pending": False,
        "payload": {"decision": "HOLD", "regressions": 1},
    }
