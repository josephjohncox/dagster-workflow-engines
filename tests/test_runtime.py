import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.runtime import execute_step, plan_tick, prepare_job, run_request

from examples.jobs import dynamic_job, empty_dynamic_job, optional_job, retry_job, static_job


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        (static_job, [{"seed"}, {"double"}]),
        (dynamic_job, [{"emit"}, {"double[a]", "double[b]"}, {"total"}]),
        (retry_job, [{"retriable"}, {"retriable"}]),
        (empty_dynamic_job, [{"empty"}, {"total"}]),
        (optional_job, [{"optional"}]),
    ],
)
def test_real_dagster_pushdown_frontiers(tmp_path, factory, expected):
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, factory)
        request = run_request(instance, run.run_id)
        seen = []
        last_steps = []
        for _ in range(30):
            tick = plan_tick(request)
            if tick["status"] == "SUCCESS":
                break
            assert tick["status"] == "STARTED"
            if not tick["steps"]:
                time.sleep(0.1)
                continue
            last_steps = tick["steps"]
            seen.append({step["key"] for step in tick["steps"]})
            # Rebuilding the plan does not mint new work or lose dynamic keys.
            assert plan_tick(request)["steps"] == tick["steps"]
            with ThreadPoolExecutor() as pool:
                list(pool.map(execute_step, tick["steps"]))
        else:
            pytest.fail("Run failed to complete")
        assert seen == expected
        finished = instance.get_run_by_id(run.run_id)
        assert finished is not None
        assert finished.is_success
        count_before = len(instance.all_logs(run.run_id))
        # Completion replay does not re-execute a successful step.
        for step in last_steps:
            execute_step(step)
        assert len(instance.all_logs(run.run_id)) == count_before
