"""Own one Dagster step subprocess and stop it when the caller dies.

The caller keeps the write end of a pipe and a unique args file for this
attempt. The helper takes the per-step flock, and if the pipe is already
closed it exits without starting Dagster. Otherwise it hands the open lock
fd to ``dagster api execute_step``. The compute process therefore holds the
fence: killing the helper does not let a retry overlap that child. Killing
the caller closes the pipe and the helper stops the Dagster session. This is
at-least-once for an interrupted step, not exactly-once for effects inside it.
"""

import fcntl
import hashlib
import os
import select
import signal
import subprocess
import sys
import threading
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from dagster import DagsterInstance
from dagster._grpc.types import ExecuteStepArgs
from dagster._serdes import deserialize_value


def run_owned_step(instance_root: str, run_id: str, step_key: str, execute_args: str) -> None:
    """Run one step. Return only after the owned child has exited."""
    if not instance_root or not run_id or not step_key or not execute_args:
        raise ValueError("A step fence requires an instance, run, step, and arguments")
    fence = _fence_path(instance_root, run_id, step_key)
    fence.parent.mkdir(parents=True, exist_ok=True)
    payload = fence.parent / f"{fence.name}.{uuid4().hex}.args"
    payload.write_text(execute_args)
    read_fd, write_fd = os.pipe()
    os.set_inheritable(read_fd, True)
    os.set_inheritable(write_fd, False)
    child = subprocess.Popen(
        [sys.executable, "-m", "dagster_workflow_engines.step_process"],
        env={
            **os.environ,
            "STEP_FENCE": str(fence),
            "STEP_ARGS_PATH": str(payload),
            "STEP_PARENT_FD": str(read_fd),
        },
        pass_fds=(read_fd,),
        start_new_session=True,
    )
    os.close(read_fd)
    try:
        return_code = child.wait()
    finally:
        os.close(write_fd)
        if child.poll() is None:
            _kill_group(child.pid)
            child.wait(timeout=10)
        _wait_for_fence(fence)
        payload.unlink(missing_ok=True)
    if return_code != 0:
        raise subprocess.CalledProcessError(return_code, "dagster api execute_step")


def _fence_path(instance_root: str, run_id: str, step_key: str) -> Path:
    digest = hashlib.sha256(f"{run_id}\0{step_key}".encode()).hexdigest()
    return Path(instance_root) / "step-fences" / digest


def _kill_group(pid: int) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        return


def _wait_for_fence(fence: Path) -> None:
    """Block until the compute process drops the inherited flock."""
    if not fence.exists():
        return
    handle = fence.open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def _parent_closed(parent_fd: int) -> bool:
    poller = select.poll()
    poller.register(parent_fd, select.POLLIN | select.POLLERR | select.POLLHUP)
    if not poller.poll(0):
        return False
    try:
        return os.read(parent_fd, 1) == b""
    except OSError:
        return True


def _already_succeeded(execute_args: str, step_key: str) -> bool:
    args = deserialize_value(execute_args, ExecuteStepArgs)
    if args.instance_ref is None:
        return False
    with DagsterInstance.from_ref(args.instance_ref) as instance:
        for entry in instance.all_logs(args.run_id):
            event = entry.dagster_event
            if event is not None and event.step_key == step_key and event.is_step_success:
                return True
    return False


def _watch_parent(parent_fd: int, dagster: subprocess.Popen) -> None:
    with suppress(OSError):
        os.read(parent_fd, 1)
    if dagster.poll() is None:
        _kill_group(dagster.pid)


def _inherit_lock(lock_fd: int) -> None:
    flags = fcntl.fcntl(lock_fd, fcntl.F_GETFD)
    fcntl.fcntl(lock_fd, fcntl.F_SETFD, flags & ~fcntl.FD_CLOEXEC)


def main() -> int:
    """Child entry. The compute process keeps the flock after exec."""
    fence = Path(os.environ["STEP_FENCE"])
    args_path = Path(os.environ["STEP_ARGS_PATH"])
    parent_fd = int(os.environ["STEP_PARENT_FD"])
    execute_args = args_path.read_text()
    args_path.unlink(missing_ok=True)
    decoded = deserialize_value(execute_args, ExecuteStepArgs)
    keys = decoded.step_keys_to_execute or ()
    if not keys:
        raise ValueError("Step arguments must name a step")
    step_key = keys[0]
    fence.parent.mkdir(parents=True, exist_ok=True)
    lock = fence.open("a+")
    fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
    dagster: subprocess.Popen | None = None
    handed_off = False
    try:
        if _parent_closed(parent_fd):
            return 0
        if _already_succeeded(execute_args, step_key):
            return 0
        _inherit_lock(lock.fileno())
        dagster = subprocess.Popen(
            [sys.executable, "-m", "dagster", "api", "execute_step", execute_args],
            pass_fds=(lock.fileno(),),
            start_new_session=True,
        )
        handed_off = True
        watcher = threading.Thread(
            target=_watch_parent, args=(parent_fd, dagster), name="step-parent-watch", daemon=True
        )
        watcher.start()
        return dagster.wait()
    finally:
        if dagster is not None and dagster.poll() is None:
            _kill_group(dagster.pid)
            dagster.wait(timeout=10)
            handed_off = False
        if not handed_off:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()
        os.close(parent_fd)


if __name__ == "__main__":
    raise SystemExit(main())
