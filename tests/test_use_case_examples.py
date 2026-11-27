"""Keep the runnable use cases and their documented outputs in sync."""

from unittest.mock import Mock

import pytest
from dagster_workflow_engines.core import Coordinator

from examples.agent_tool import request_evaluation
from examples.evaluation_job import evaluation_job
from examples.evaluation_pipeline import evaluate_pipeline

SUMMARY = {"cases": 3, "passed": 2, "failed": 1}


def test_evaluation_job_emits_the_documented_scores():
    result = evaluation_job.execute_in_process()
    assert result.success
    assert result.output_for_node("summarize_evaluation") == SUMMARY


def test_sql_then_substrait_pipeline_reuses_committed_queries(tmp_path, monkeypatch):
    artifact, summary = evaluate_pipeline(tmp_path, "fixture-v1")
    assert summary == SUMMARY
    assert artifact.local_path().is_file()
    assert len(list(tmp_path.glob("*.substrait"))) == 1

    def unexpected_compute():
        pytest.fail("Retry must reuse the exact saved plan and committed queries")

    monkeypatch.setattr("examples.evaluation_pipeline.compile_report_plan", unexpected_compute)
    monkeypatch.setattr("datafusion_workflows.runner.SessionContext", unexpected_compute)
    assert evaluate_pipeline(tmp_path, "fixture-v1") == (artifact, SUMMARY)


@pytest.mark.parametrize("wait_for_run", [False, True])
def test_agent_example_reuses_its_request_and_only_selects_the_evaluation_target(wait_for_run):
    coordinator = Mock(spec=Coordinator)
    request_evaluation(coordinator, "ticket-42", wait_for_run=wait_for_run)
    request_evaluation(coordinator, "ticket-42", wait_for_run=wait_for_run)
    first, second = coordinator.submit.call_args_list
    assert first == second
    key, submission = first.args
    assert key == "example:agent:evaluate:ticket-42"
    assert submission.workflow == "dagster.trigger.v1"
    assert submission.payload == {
        "target": "evaluate",
        "submission_key": key,
        "wait": wait_for_run,
    }
