"""Require tests to fail when a shipped SQL guard is edited.

This is mutation testing of a storage contract, not a proof: the lease update in
``Mailbox._finish`` stays trusted. Each mutant edits a temporary copy of
``packages/workflow-ipc/src`` that is put first on ``PYTHONPATH``; the
unmodified copy must pass first so a failure cannot come from the harness.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "packages" / "workflow-ipc" / "src"
SPEC = ROOT / "verification" / "sql_mutants.json"


def run_tests(source: Path, tests: list[str]) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "PYTHONPATH": str(source)}
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-rf", *tests],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )


def main() -> int:
    spec = json.loads(SPEC.read_text())
    failures = []
    with tempfile.TemporaryDirectory(prefix="sql-mutants-") as temporary:
        base = Path(temporary) / "control"
        shutil.copytree(SOURCE, base, ignore=shutil.ignore_patterns("__pycache__", ".mypy_cache*"))
        control = run_tests(base, spec["tests"])
        if control.returncode != 0 or "passed" not in control.stdout:
            print("FAILED: the unmodified source does not pass:\n" + control.stdout[-1500:])
            return 1
        print(f"control: {control.stdout.strip().splitlines()[-1]}")
        for mutant in spec["mutants"]:
            copy = Path(temporary) / "mutant"
            shutil.rmtree(copy, ignore_errors=True)
            shutil.copytree(SOURCE, copy, ignore=shutil.ignore_patterns("__pycache__"))
            path = copy / mutant["file"]
            text = path.read_text()
            if text.count(mutant["old"]) != 1:
                failures.append(f"{mutant['name']}: the edit does not match exactly once")
                continue
            path.write_text(text.replace(mutant["old"], mutant["new"], 1))
            result = run_tests(copy, spec["tests"])
            if result.returncode == 0 or f"FAILED {mutant['failing']}" not in result.stdout:
                failures.append(f"{mutant['name']}: not detected by {mutant['failing']}")
            else:
                print(f"detected: {mutant['name']} (fails {mutant['failing']})")
    for failure in failures:
        print(f"FAILED: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
