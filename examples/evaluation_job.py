"""Score a small AI evaluation dataset in mapped Dagster steps."""

from collections.abc import Iterator

from dagster import DynamicOut, DynamicOutput, OpExecutionContext, job, op

from examples.evaluation_fixture import CASES, passes


@op(out=DynamicOut(str))
def evaluation_cases() -> Iterator[DynamicOutput[str]]:
    for case_id in CASES:
        yield DynamicOutput(case_id, mapping_key=case_id)


@op
def score_case(case_id: str) -> bool:
    return passes(case_id)


@op
def summarize_evaluation(context: OpExecutionContext, scores: list[bool]) -> dict[str, int]:
    passed = sum(scores)
    summary = {"cases": len(scores), "passed": passed, "failed": len(scores) - passed}
    context.add_output_metadata(summary)
    return summary


@job
def evaluation_job():
    summarize_evaluation(evaluation_cases().map(score_case).collect())
