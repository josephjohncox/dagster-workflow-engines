"""Keep the release report and lost-receipt walkthrough tied to real behavior."""

from dagster import DagsterInstance
from datafusion_workflows.runner import DataFusionRunner, Query

from examples.lost_receipt import demonstrate
from examples.release_gate import GATE_SQL, score_reference
from examples.release_gate_job import gate_artifacts, release_gate_job


def test_sql_gate_finds_the_regression_hidden_in_the_aggregate(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAFUSION_DATABASE_URL", f"sqlite:///{tmp_path}/stage.db")
    monkeypatch.setenv("DATAFUSION_ARTIFACT_ROOT", str(tmp_path / "artifacts"))
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        result = release_gate_job.execute_in_process(instance=instance)
        assert result.success
        scores = score_reference(instance, result.run_id)

    artifacts = gate_artifacts()
    assert artifacts.database is not None
    runner = DataFusionRunner(artifacts.database, artifacts)
    reference = runner.run("report", Query.sql(GATE_SQL), {"scores": scores})
    assert runner.run("report", Query.sql(GATE_SQL), {"scores": scores}) == reference
    assert artifacts.read_table(reference).to_pylist() == [
        {
            "cases": 3,
            "baseline_passed": 2,
            "candidate_passed": 2,
            "regressions": 1,
            "decision": "HOLD",
        }
    ]


def test_flight_receipt_loss_reopens_and_delivers_one_message(tmp_path):
    assert demonstrate(tmp_path) == {
        "message_id": "release-42/report",
        "flight_sends": 2,
        "receiver_deliveries": 1,
        "sender_pending": False,
        "payload": {"decision": "HOLD", "regressions": 1},
    }
