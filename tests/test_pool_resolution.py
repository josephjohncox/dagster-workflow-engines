"""Pool resolution must follow real Dagster step handles, not definition names."""

import pytest
from dagster import DagsterInstance, graph, job, op
from dagster._core.execution.api import create_execution_plan
from dagster._grpc.types import ExecuteStepArgs
from dagster_workflow_engines.runtime import _pool_for, prepare_job


@op(pool="only-one")
def scoped_work():
    return 1


@job
def aliases_job():
    scoped_work.alias("one")()
    scoped_work.alias("two")()


@graph
def inner_graph():
    scoped_work()


@job
def nested_job():
    inner_graph()


@op(tags={"dagster/concurrency_key": "legacy-one"})
def tagged_work():
    return 1


@job
def legacy_job():
    tagged_work()


@pytest.mark.parametrize("definition", [aliases_job, nested_job, legacy_job])
def test_pool_matches_actual_execution_step_metadata(tmp_path, definition):
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, definition)
        assert run.job_code_origin is not None
        for step in create_execution_plan(definition).get_all_steps_in_topo_order():
            expected = step.pool or (step.tags or {}).get("dagster/concurrency_key")
            assert expected is not None
            args = ExecuteStepArgs(
                job_origin=run.job_code_origin,
                run_id=run.run_id,
                step_keys_to_execute=[step.key],
                instance_ref=instance.get_ref(),
            )
            assert _pool_for(instance, args, step.key) == expected, (
                "The adapter omitted a declared pool for an aliased, nested, or legacy-tagged step"
            )
