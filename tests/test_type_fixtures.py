"""Wrong identity, receipt and stage uses must be rejected by ty, at the marked lines.

The negative fixtures are excluded from the ordinary ``ty check``. Each marked
line carries ``# expect: <rule>[, <rule>]``; the diagnostics ty reports for the
fixture must match those markers exactly, so an unrelated import or syntax error
cannot satisfy the test.
"""

import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "type_fixtures"
TY = Path(sys.executable).parent / "ty"
DIAGNOSTIC = re.compile(r"^.+?:(\d+):\d+: (?:error|warning)\[([a-z-]+)\]")


def run_ty(fixture: Path) -> subprocess.CompletedProcess[str]:
    assert TY.exists(), "ty must be installed in the test environment"
    return subprocess.run(
        [str(TY), "check", "--output-format", "concise", str(fixture)],
        capture_output=True,
        text=True,
        cwd=FIXTURES.parent.parent,
        timeout=120,
    )


def expected_diagnostics(fixture: Path) -> Counter[tuple[int, str]]:
    expected: Counter[tuple[int, str]] = Counter()
    for number, line in enumerate(fixture.read_text().splitlines(), 1):
        if "# expect:" in line:
            for rule in line.split("# expect:")[1].split(","):
                expected[(number, rule.strip())] += 1
    return expected


def test_correct_uses_pass_ty():
    result = run_ty(FIXTURES / "positive_roles.py")
    assert result.returncode == 0, result.stdout + result.stderr


def test_wrong_uses_are_rejected_at_the_marked_lines():
    fixture = FIXTURES / "negative_roles.py"
    expected = expected_diagnostics(fixture)
    assert len(expected) >= 6
    result = run_ty(fixture)
    assert result.returncode == 1, result.stdout + result.stderr
    reported = Counter(
        (int(match[1]), match[2])
        for line in result.stdout.splitlines()
        if (match := DIAGNOSTIC.match(line))
    )
    assert reported == expected, result.stdout


@pytest.mark.parametrize("name", ["negative_roles.py"])
def test_negative_fixtures_are_outside_the_ordinary_type_check(name):
    result = subprocess.run(
        [str(TY), "check", "--output-format", "concise"],
        capture_output=True,
        text=True,
        cwd=FIXTURES.parent.parent,
        timeout=300,
    )
    assert result.returncode == 0, result.stdout
    assert name not in result.stdout
