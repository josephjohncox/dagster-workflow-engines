"""Declared pools exclude each other for aliased, nested, and dynamic steps."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dagster import DagsterInstance
from dagster_workflow_engines.runtime import execute_step, plan_tick, prepare_job, run_request

from tests.crashlib import release
from tests.pool_cases import alias_pool_job, dynamic_pool_job, nested_pool_job


def _wait_entered(root: Path, pending: set[str]) -> str:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        inside = []
        for name in sorted(pending):
            ready = (root / f"entered-{name}.ready").exists()
            released = (root / f"entered-{name}.release").exists()
            if ready and not released:
                inside.append(name)
        if len(inside) > 1:
            raise AssertionError(f"pooled steps overlapped: {inside}")
        if len(inside) == 1:
            return inside[0]
        time.sleep(0.01)
    raise TimeoutError(f"no pooled step entered from {pending}")


def _run_batch(root: Path, steps: list[dict], pending: set[str]) -> set[str]:
    with ThreadPoolExecutor(max_workers=max(len(steps), 1)) as pool:
        futures = [pool.submit(execute_step, step) for step in steps]
        seen: list[str] = []
        while len(seen) < len(steps):
            name = _wait_entered(root, pending - set(seen))
            seen.append(name)
            release(root, f"entered-{name}")
        for future in futures:
            future.result(timeout=30)
    return set(seen)


def _exclude(tmp_path: Path, job, labels: set[str]) -> None:
    root = tmp_path / "pool"
    os.environ["POOL_BARRIER_DIR"] = str(root)
    (tmp_path / "dagster").mkdir()
    root.mkdir()
    with DagsterInstance.local_temp(str(tmp_path / "dagster")) as instance:
        storage = instance.event_log_storage
        assert storage.supports_global_concurrency_limits
        storage.set_concurrency_slots("only-one", 1)
        run = prepare_job(instance, job)
        request = run_request(instance, run.run_id)
        pending = set(labels)
        while pending:
            tick = plan_tick(request)
            assert tick["status"] == "STARTED", tick
            upstream = [
                step
                for step in tick["steps"]
                if step["key"] in {"label_left", "label_right", "emit_labels"}
                or step["key"].startswith("label_")
            ]
            if upstream:
                for step in upstream:
                    execute_step(step)
                continue
            pending -= _run_batch(root, tick["steps"], pending)
        assert plan_tick(request)["status"] == "SUCCESS"
        assert not (root / "OVERLAP").exists()


def test_aliased_pool_steps_are_mutually_exclusive(tmp_path):
    _exclude(tmp_path, alias_pool_job, {"left", "right"})


def test_nested_pool_steps_are_mutually_exclusive(tmp_path):
    _exclude(tmp_path, nested_pool_job, {"left", "right"})


def test_dynamic_pool_steps_are_mutually_exclusive(tmp_path):
    _exclude(tmp_path, dynamic_pool_job, {"dyn-a", "dyn-b"})
