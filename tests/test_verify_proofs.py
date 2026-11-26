"""The proof runner fails closed. These tests use stand-ins for Nagini, never the JVM."""

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "verify_proofs.py"
spec = importlib.util.spec_from_file_location("verify_proofs", SCRIPT)
assert spec is not None and spec.loader is not None
verify_proofs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify_proofs)

TOOLS = verify_proofs.Tools(Path("nagini"), Path("z3"), Path("python"), "/jdk")
MANIFEST = json.loads(verify_proofs.MANIFEST.read_text())
TARGET = MANIFEST["targets"][0]
ROOTS = verify_proofs.source_roots(MANIFEST)


def completed(stdout="", returncode=0, stderr=""):
    return subprocess.CompletedProcess(["nagini"], returncode, stdout, stderr)


def stub_nagini(monkeypatch, result):
    monkeypatch.setattr(verify_proofs, "run_nagini", lambda *_args: result)


@pytest.mark.parametrize("took", ["1 seconds.", "4.35 seconds."])
def test_the_native_success_output_is_accepted(monkeypatch, took):
    stub_nagini(monkeypatch, completed(f"Verification successful\nVerification took {took}\n"))
    verify_proofs.check_positive(TOOLS, TARGET, ROOTS, 1)


@pytest.mark.parametrize(
    "result",
    [
        completed("Verification failed\nErrors:\nPostcondition might not hold.\n", 1),
        completed("Verification successful\n", 1),
        completed("", 0),
        completed("Verification successful\n", 0, "warning on stderr"),
        completed("Translation failed\nType error: Any\n", 1),
        completed("Verification took 1 seconds.\n", 0),
        completed("Verification successful\nUNKNOWN: obligations skipped\n", 0),
        completed("Verification successful\nVerification took 1.5 seconds.\nUNKNOWN\n", 0),
        completed("Verification successful\nVerification took 1.5 seconds.\nerror: skipped\n", 0),
        completed("warning\nVerification successful\nVerification took 1.5 seconds.\n", 0),
        completed("Verification successful\n", 0),
    ],
)
def test_anything_but_a_clean_success_fails(monkeypatch, result):
    stub_nagini(monkeypatch, result)
    with pytest.raises(verify_proofs.Failure):
        verify_proofs.check_positive(TOOLS, TARGET, ROOTS, 1)


def test_a_timeout_is_not_a_proof(monkeypatch):
    def timed_out(*_args, **_kwargs):
        raise subprocess.TimeoutExpired("nagini", 1)

    monkeypatch.setattr(subprocess, "run", timed_out)
    with pytest.raises(verify_proofs.Failure, match="timed out"):
        verify_proofs.run_nagini(TOOLS, Path("."), "x.py", "", 1)


@pytest.mark.parametrize("target", MANIFEST["targets"], ids=lambda t: t["name"])
def test_a_mutant_that_verifies_is_a_failure(monkeypatch, target):
    stub_nagini(monkeypatch, completed("Verification successful\nVerification took 1 seconds.\n"))
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        verify_proofs.check_mutants(TOOLS, target, ROOTS, 1)


def test_a_mutant_rejected_for_another_reason_is_a_failure(monkeypatch):
    stub_nagini(monkeypatch, completed("Translation failed\nType error: x\n", 1))
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        verify_proofs.check_mutants(TOOLS, TARGET, ROOTS, 1)
    stub_nagini(
        monkeypatch,
        completed("Verification failed\nErrors:\nSome other assertion might not hold.\n", 1),
    )
    with pytest.raises(verify_proofs.Failure, match="not rejected"):
        verify_proofs.check_mutants(TOOLS, TARGET, ROOTS, 1)


@pytest.mark.parametrize("target", MANIFEST["targets"], ids=lambda t: t["name"])
def test_every_mutant_edits_the_shipped_source_and_names_its_diagnostic(target):
    source = (verify_proofs.ROOT / target["root"] / target["file"]).read_text()
    assert len(target["mutants"]) >= 4
    for mutant in target["mutants"]:
        assert source.count(mutant["old"]) == 1, mutant["name"]
        assert mutant["old"] != mutant["new"]
        assert "might not hold" in mutant["diagnostic"]


def test_the_manifest_has_no_trivial_targets():
    names = [t["name"] for t in MANIFEST["targets"]]
    assert len(names) == len(set(names))
    for target in MANIFEST["targets"]:
        assert target["functions"] and target["call_sites"]


def test_missing_tooling_fails(tmp_path):
    with pytest.raises(verify_proofs.Failure, match="verify:setup"):
        verify_proofs.check_tools(tmp_path / "absent")
