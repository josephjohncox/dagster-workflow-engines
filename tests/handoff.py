"""Exercise the real executor in a bounded, independently owned client process."""

import json
import os
import signal
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from dagster import DagsterInstance, execute_job, reconstructable

from examples.step_jobs import dynamic_step_job, step_job


class HandoffTimeout(AssertionError):
    """A native executor regression failed the test instead of hanging the suite."""


def _run_bounded(command: list[str], environment: dict, log: Path, timeout: float) -> None:
    if timeout <= 0:
        raise ValueError("Handoff timeout must be positive")
    with log.open("w") as output:
        log.chmod(0o600)
        child = subprocess.Popen(
            command,
            env=environment,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired as error:
            raise HandoffTimeout(f"Native handoff deadline expired; inspect {log}") from error
        finally:
            # This session is created by this helper, never a caller-owned shell.
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            child.wait(timeout=10)
    if code != 0:
        raise AssertionError(f"Native handoff client exited {code}; inspect {log}")


def check_step_handoff(tmp_path, config, *, timeout: float = 90) -> None:
    """Run each real job with a client deadline; the engine worker stays separate.

    The service fixture owns backend shutdown. A failed test's queue and app
    identity must be unique so durable leftovers cannot affect another test.
    """
    for index in range(2):
        home = tmp_path / f"steps-{index}"
        home.mkdir()
        environment = {
            **os.environ,
            "HANDOFF_HOME": str(home),
            "HANDOFF_CONFIG": json.dumps(config),
            "HANDOFF_JOB": str(index),
        }
        _run_bounded(
            [sys.executable, "-m", "tests.handoff"],
            environment,
            tmp_path / f"handoff-{index}.log",
            timeout,
        )


def main() -> None:
    home = os.environ["HANDOFF_HOME"]
    config = json.loads(os.environ["HANDOFF_CONFIG"])
    job = [step_job, dynamic_step_job][int(os.environ["HANDOFF_JOB"])]
    with (
        DagsterInstance.local_temp(home) as instance,
        execute_job(
            reconstructable(job),
            instance=instance,
            run_config={"execution": {"config": config}},
        ) as result,
    ):
        if not result.success:
            raise AssertionError("Native step-handoff job did not succeed")


if __name__ == "__main__":
    main()
