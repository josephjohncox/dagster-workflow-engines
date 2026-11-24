"""Separate Dagster instances cannot share a run/step pool-cache entry."""

from collections import OrderedDict
from uuid import uuid4

from dagster import DagsterInstance, job, op
from dagster._grpc.types import ExecuteStepArgs
from dagster_workflow_engines import runtime
from dagster_workflow_engines.runtime import _pool_for, prepare_job

from tests.test_pool_resolution import aliases_job


@op
def unpooled():
    return 1


@job
def unpooled_job():
    unpooled.alias("one")()


def test_same_run_id_in_different_instances_has_separate_pool_metadata(tmp_path):
    run_id = str(uuid4())
    results = []
    for index, definition in enumerate([aliases_job, unpooled_job]):
        home = tmp_path / str(index)
        home.mkdir()
        with DagsterInstance.local_temp(str(home)) as instance:
            run = prepare_job(instance, definition, run_id=run_id)
            assert run.job_code_origin is not None
            args = ExecuteStepArgs(
                job_origin=run.job_code_origin,
                run_id=run_id,
                step_keys_to_execute=["one"],
                instance_ref=instance.get_ref(),
            )
            results.append(_pool_for(instance, args, "one"))
    assert results == ["only-one", None]


def test_pool_cache_evicts_old_metadata(monkeypatch):
    monkeypatch.setattr(runtime, "POOL_CACHE_MAXSIZE", 3)
    monkeypatch.setattr(runtime, "_resolved_pools", OrderedDict())
    for index in range(8):
        runtime._remember_pool(("instance", str(index), "step"), "pool")
    assert list(runtime._resolved_pools) == [
        ("instance", str(index), "step") for index in (5, 6, 7)
    ]
