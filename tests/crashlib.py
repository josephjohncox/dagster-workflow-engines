"""Synchronized barriers and process-group kills for crash tests."""

import os
import signal
import subprocess
import time
from pathlib import Path


def publish(directory: str | Path, name: str) -> None:
    """Atomically publish ``name.ready`` without waiting."""
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    ready = root / f"{name}.ready"
    pending = root / f"{name}.ready.pending"
    pending.write_text("ready")
    os.replace(pending, ready)


def barrier(directory: str | Path, name: str) -> None:
    """Publish ``name.ready`` and block until ``name.release`` appears."""
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    ready = root / f"{name}.ready"
    pending = root / f"{name}.ready.pending"
    pending.write_text("ready")
    os.replace(pending, ready)
    release = root / f"{name}.release"
    while not release.exists():
        time.sleep(0.01)


def wait_ready(directory: str | Path, name: str, timeout: float = 40) -> None:
    ready = Path(directory) / f"{name}.ready"
    deadline = time.monotonic() + timeout
    while not ready.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Barrier {name} was not reached")
        time.sleep(0.01)


def release(directory: str | Path, name: str) -> None:
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    target = root / f"{name}.release"
    pending = root / f"{name}.release.pending"
    pending.write_text("release")
    os.replace(pending, target)


def wait_until(predicate, timeout: float = 40, message: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(message)
        time.sleep(0.01)


def open_logged_process(args: list[str], env: dict, log_path: Path) -> subprocess.Popen:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log = log_path.open("w")
    return subprocess.Popen(
        args,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )


def kill_group(process: subprocess.Popen) -> None:
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            process.kill()
    process.wait(timeout=10)


def child_env(extra: dict) -> dict:
    root = str(Path(__file__).resolve().parents[1])
    current = os.environ.get("PYTHONPATH", "")
    return {
        **os.environ,
        "PYTHONPATH": root + (os.pathsep + current if current else ""),
        **extra,
    }
