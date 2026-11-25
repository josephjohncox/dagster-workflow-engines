"""The proof runner fails closed. These tests use stand-ins for Nagini, never the JVM."""

import importlib.util
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "verify_proofs.py"
spec = importlib.util.spec_from_file_location("verify_proofs", SCRIPT)
assert spec is not None and spec.loader is not None
verify_proofs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify_proofs)

TOOLS = verify_proofs.Tools(Path("nagini"), Path("z3"), Path("python"), "/jdk")


def completed(stdout="", returncode=0, stderr=""):
    return subprocess.CompletedProcess(["nagini"], returncode, stdout, stderr)


def stub_nagini(monkeypatch, result):
    monkeypatch.setattr(verify_proofs, "run_nagini", lambda *_args: result)


def test_a_clean_success_is_accepted(monkeypatch):
    stub_nagini(monkeypatch, completed("Verification successful\nVerification took 1 seconds.\n"))
    verify_proofs.check_positive(TOOLS, Path("."), 1)


@pytest.mark.parametrize(
    "result",
    [
        completed("Verification failed\nErrors:\nPostcondition might not hold.\n", 1),
        completed("Verification successful\n", 1),
        completed("", 0),
        completed("Verification successful\n", 0, "warning on stderr"),
        completed("Translation failed\nType error: Any\n", 1),
        completed("Verification took 1 seconds.\n", 0),
    ],
)
def test_anything_but_a_clean_success_fails(monkeypatch, result):
    stub_nagini(monkeypatch, result)
    with pytest.raises(verify_proofs.Failure):
        verify_proofs.check_positive(TOOLS, Path("."), 1)


def test_a_timeout_is_not_a_proof(monkeypatch):
    def timed_out(*_args, **_kwargs):
        raise subprocess.TimeoutExpired("nagini", 1)

    monkeypatch.setattr(subprocess, "run", timed_out)
    with pytest.raises(verify_proofs.Failure, match="timed out"):
        verify_proofs.run_nagini(TOOLS, Path("."), 1)


def mutant_outcome(monkeypatch, result):
    stub_nagini(monkeypatch, result)
    verify_proofs.check_mutants(TOOLS, 1)


def test_a_mutant_that_verifies_is_a_failure(monkeypatch):
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        mutant_outcome(monkeypatch, completed("Verification successful\n"))


def test_a_mutant_rejected_for_another_reason_is_a_failure(monkeypatch):
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        mutant_outcome(monkeypatch, completed("Translation failed\nType error: x\n", 1))
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        mutant_outcome(
            monkeypatch,
            completed("Verification failed\nErrors:\nSome other assertion might not hold.\n", 1),
        )


def test_every_mutant_is_applied_to_the_shipped_source_and_names_its_diagnostic():
    import json

    spec = json.loads((SCRIPT.parent.parent / "verification" / "proof_mutants.json").read_text())
    source = (verify_proofs.SOURCE_ROOT / spec["target"]).read_text()
    assert len(spec["mutants"]) >= 10
    for mutant in spec["mutants"]:
        assert source.count(mutant["old"]) == 1, mutant["name"]
        assert mutant["old"] != mutant["new"]
        assert "might not hold" in mutant["diagnostic"]


def test_missing_tooling_fails(tmp_path):
    with pytest.raises(verify_proofs.Failure, match="verify:setup"):
        verify_proofs.check_tools(tmp_path / "absent")
