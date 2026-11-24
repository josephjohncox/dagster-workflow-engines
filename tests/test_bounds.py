"""Frontier, payload, pool, and code-origin limits."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from dagster import DagsterInstance
from dagster_workflow_engines.limits import (
    ORCHESTRATION_CODE_VERSION,
    UnsupportedExecution,
    assert_pools_enforceable,
    assert_supported_code,
    require_code_version,
)
from dagster_workflow_engines.runtime import execute_step, plan_tick, prepare_job, run_request

from tests.crash_targets import fanout_job, pooled_job
from tests.crashlib import release


def test_code_version_contract_rejects_other_history():
    assert require_code_version(None) == ORCHESTRATION_CODE_VERSION
    assert require_code_version(ORCHESTRATION_CODE_VERSION) == ORCHESTRATION_CODE_VERSION
    with pytest.raises(UnsupportedExecution, match="Incompatible orchestration replay"):
        require_code_version("dagster-workflow-engines.orchestration/0")


def test_repository_load_data_and_heterogeneous_code_fail_clearly():
    class Loaded:
        has_repository_load_data = True
        job_code_origin = None

    with pytest.raises(UnsupportedExecution, match="Repository load data"):
        assert_supported_code(Loaded())

    class Pointer:
        pass

    class Origin:
        class repository_origin:
            code_pointer = Pointer()

    class Heterogeneous:
        has_repository_load_data = False
        job_code_origin = Origin()

    with pytest.raises(UnsupportedExecution, match="Heterogeneous code origin"):
        assert_supported_code(Heterogeneous())


def test_pools_rejected_when_storage_cannot_enforce_them():
    class Storage:
        supports_global_concurrency_limits = False

    class Instance:
        event_log_storage = Storage()

    with pytest.raises(UnsupportedExecution, match="Concurrency pools cannot be enforced"):
        assert_pools_enforceable(Instance(), {"left": "only-one"})


def test_high_fanout_frontier_is_bounded(tmp_path):
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, fanout_job)
        request = run_request(instance, run.run_id)
        sizes = []
        for _ in range(10):
            tick = plan_tick(request)
            if tick["status"] == "SUCCESS":
                break
            assert len(tick["steps"]) <= 32
            if tick["steps"] and tick["steps"][0]["key"].startswith("echo"):
                sizes.append(len(tick["steps"]))
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(execute_step, tick["steps"]))
        else:
            pytest.fail("fanout did not finish")
        assert sizes == [32, 8]
        finished = instance.get_run_by_id(run.run_id)
        assert finished is not None and finished.is_success


def test_frontier_reply_bytes_split_before_the_step_cap(tmp_path, monkeypatch):
    monkeypatch.setattr("dagster_workflow_engines.runtime.MAX_FRONTIER_REPLY_BYTES", 20_000)
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, fanout_job)
        request = run_request(instance, run.run_id)
        sizes = []
        for _ in range(80):
            tick = plan_tick(request)
            if tick["status"] == "SUCCESS":
                break
            if tick["steps"] and tick["steps"][0]["key"].startswith("echo"):
                encoded = json.dumps(tick, separators=(",", ":")).encode()
                assert len(encoded) <= 20_000
                assert len(tick["steps"]) < 32
                sizes.append(len(tick["steps"]))
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(execute_step, tick["steps"]))
        else:
            pytest.fail("fanout did not finish under the reply cap")
        assert sum(sizes) == 40
        assert max(sizes) < 32


def test_oversized_step_payload_fails_before_execution(tmp_path, monkeypatch):
    monkeypatch.setattr("dagster_workflow_engines.runtime.MAX_STEP_PAYLOAD_BYTES", 1)
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        run = prepare_job(instance, fanout_job)
        request = run_request(instance, run.run_id)
        with pytest.raises(UnsupportedExecution, match="payload"):
            plan_tick(request)
        recorded = instance.get_run_by_id(run.run_id)
        assert recorded is not None and recorded.status.value != "SUCCESS"


def test_pool_slots_are_mutually_exclusive(tmp_path, monkeypatch):
    monkeypatch.setenv("POOL_BARRIER_DIR", str(tmp_path / "pool"))
    (tmp_path / "dagster").mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        run = prepare_job(instance, pooled_job)
        request = run_request(instance, run.run_id)
        if not instance.event_log_storage.supports_global_concurrency_limits:
            with pytest.raises(UnsupportedExecution, match="Concurrency pools"):
                plan_tick(request)
            return
        instance.event_log_storage.set_concurrency_slots("only-one", 1)
        tick = plan_tick(request)
        assert {step["key"] for step in tick["steps"]} == {"left", "right"}
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(execute_step, step) for step in tick["steps"]]
            remaining = {"entered-left", "entered-right"}
            seen = []
            while remaining:
                name = _next_ready(tmp_path / "pool", remaining)
                seen.append(name)
                remaining.remove(name)
                assert len(list((tmp_path / "pool").glob("entered-*.ready"))) == len(seen)
                release(tmp_path / "pool", name)
            for future in futures:
                future.result(timeout=20)
        assert plan_tick(request)["status"] == "SUCCESS"


def _next_ready(root, names: set[str]) -> str:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for name in names:
            if (root / f"{name}.ready").exists():
                return name
        time.sleep(0.01)
    raise TimeoutError(f"No pooled step reached a barrier from {names}")
