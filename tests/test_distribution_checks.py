"""Tests for scripts/check_distributions.py using tiny generated archives."""

from __future__ import annotations

import io
import tarfile
import zipfile
from pathlib import Path

import pytest

from scripts import check_distributions as checker

LICENSE = b"Apache License fake text\n"
PACKAGES = {
    "workflow_ipc": "workflow-ipc",
    "datafusion_workflows": "datafusion-workflows",
    "dagster_workflow_engines": "dagster-workflow-engines",
}


def metadata(name: str, *, expression: str = "Apache-2.0", requires: tuple[str, ...] = ()) -> bytes:
    lines = ["Metadata-Version: 2.5", f"Name: {name}", "Version: 0.1.0"]
    lines.append(f"License-Expression: {expression}")
    lines.extend(f"Requires-Dist: {requirement}" for requirement in requires)
    return ("\n".join(lines) + "\n").encode()


def write_wheel(
    dist: Path,
    package: str,
    *,
    license_bytes: bytes | None = LICENSE,
    typed: bool = True,
    expression: str = "Apache-2.0",
    requires: tuple[str, ...] = (),
) -> None:
    info = f"{package}-0.1.0.dist-info"
    with zipfile.ZipFile(dist / f"{package}-0.1.0-py3-none-any.whl", "w") as archive:
        archive.writestr(f"{package}/__init__.py", "")
        if typed:
            archive.writestr(f"{package}/py.typed", "")
        archive.writestr(
            f"{info}/METADATA",
            metadata(PACKAGES[package], expression=expression, requires=requires),
        )
        if license_bytes is not None:
            archive.writestr(f"{info}/licenses/LICENSE", license_bytes)


def write_sdist(dist: Path, package: str, *, license_bytes: bytes | None = LICENSE) -> None:
    root = f"{package}-0.1.0"
    with tarfile.open(dist / f"{root}.tar.gz", "w:gz") as archive:
        files = {f"{root}/PKG-INFO": b"Name: x\n"}
        if license_bytes is not None:
            files[f"{root}/LICENSE"] = license_bytes
        for name, data in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    directory = tmp_path / "dist"
    directory.mkdir()
    (tmp_path / "LICENSE").write_bytes(LICENSE)
    for package in PACKAGES:
        write_wheel(directory, package)
        write_sdist(directory, package)
    return directory


def run(dist: Path) -> list[str]:
    return checker.check_distributions(dist, dist.parent / "LICENSE")


def test_valid_distributions_pass(dist: Path) -> None:
    assert run(dist) == []


def test_optional_forbidden_dependencies_and_dagster_in_adapter_pass(dist: Path) -> None:
    write_wheel(dist, "workflow_ipc", requires=("temporalio>=1; extra == 'temporal'",))
    write_wheel(dist, "dagster_workflow_engines", requires=("dagster>=1.13",))
    assert run(dist) == []


@pytest.mark.parametrize("marker", ["extra == 'dbos'", 'extra == "dbos"', "extra=='dbos'"])
def test_exact_extra_marker_is_optional(dist: Path, marker: str) -> None:
    write_wheel(dist, "dagster_workflow_engines", requires=(f"dbos>=3; {marker}",))
    assert run(dist) == []


def test_empty_directory_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "LICENSE").write_bytes(LICENSE)
    empty = tmp_path / "dist"
    empty.mkdir()
    errors = run(empty)
    assert len(errors) == 6
    assert all("missing" in error for error in errors)


def test_missing_directory_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "LICENSE").write_bytes(LICENSE)
    assert "does not exist" in run(tmp_path / "nope")[0]


@pytest.mark.parametrize("suffix", ["-0.1.0-py3-none-any.whl", "-0.1.0.tar.gz"])
def test_missing_distribution_is_rejected(dist: Path, suffix: str) -> None:
    (dist / f"workflow_ipc{suffix}").unlink()
    errors = run(dist)
    assert len(errors) == 1
    assert "workflow_ipc: missing" in errors[0]


def test_missing_wheel_license_is_rejected(dist: Path) -> None:
    write_wheel(dist, "workflow_ipc", license_bytes=None)
    assert any("licenses/LICENSE" in error for error in run(dist))


def test_changed_wheel_license_is_rejected(dist: Path) -> None:
    write_wheel(dist, "workflow_ipc", license_bytes=LICENSE + b"x")
    assert any(".whl: LICENSE differs" in error for error in run(dist))


def test_missing_sdist_license_is_rejected(dist: Path) -> None:
    write_sdist(dist, "datafusion_workflows", license_bytes=None)
    assert any("missing datafusion_workflows-0.1.0/LICENSE" in error for error in run(dist))


def test_changed_sdist_license_is_rejected(dist: Path) -> None:
    write_sdist(dist, "datafusion_workflows", license_bytes=b"MIT")
    assert any(".tar.gz: LICENSE differs" in error for error in run(dist))


def test_wrong_license_expression_is_rejected(dist: Path) -> None:
    write_wheel(dist, "workflow_ipc", expression="MIT")
    assert any("License-Expression is 'MIT'" in error for error in run(dist))


def test_missing_typing_marker_is_rejected(dist: Path) -> None:
    write_wheel(dist, "dagster_workflow_engines", typed=False)
    assert any("missing dagster_workflow_engines/py.typed" in error for error in run(dist))


@pytest.mark.parametrize(
    ("package", "requirement"),
    [
        ("workflow_ipc", "dagster>=1.13"),
        ("workflow_ipc", "Temporalio>=1"),
        ("datafusion_workflows", "dagster>=1.13; python_version >= '3.13'"),
        ("datafusion_workflows", "dbos>=3"),
        ("dagster_workflow_engines", "temporalio>=1"),
        ("dagster_workflow_engines", "dbos>=3"),
        ("dagster_workflow_engines", "dbos; extra != 'foo'"),
        ("dagster_workflow_engines", "temporalio; python_version >= '3.13' or extra == 'temporal'"),
        ("dagster_workflow_engines", "dbos; platform_release == 'extra-special'"),
        ("dagster_workflow_engines", "dbos; extra == 'a' and python_version >= '3.13'"),
        ("dagster_workflow_engines", "dbos; extra == foo"),
    ],
)
def test_mandatory_forbidden_dependency_is_rejected(
    dist: Path, package: str, requirement: str
) -> None:
    write_wheel(dist, package, requires=(requirement,))
    assert any("forbidden mandatory dependency" in error for error in run(dist))


def test_malformed_archives_are_reported_not_raised(dist: Path) -> None:
    (dist / "workflow_ipc-0.1.0-py3-none-any.whl").write_bytes(b"not a zip")
    (dist / "workflow_ipc-0.1.0.tar.gz").write_bytes(b"not a tar")
    errors = run(dist)
    assert any("malformed wheel" in error for error in errors)
    assert any("malformed sdist" in error for error in errors)


def test_ambiguous_distribution_is_rejected(dist: Path) -> None:
    write_sdist(dist, "workflow_ipc")
    (dist / "workflow_ipc-0.2.0.tar.gz").write_bytes(
        (dist / "workflow_ipc-0.1.0.tar.gz").read_bytes()
    )
    assert any("ambiguous" in error for error in run(dist))


def test_missing_root_license_is_rejected(dist: Path) -> None:
    (dist.parent / "LICENSE").unlink()
    assert "cannot read root license" in run(dist)[0]


def test_main_exit_codes(dist: Path, capsys: pytest.CaptureFixture[str]) -> None:
    license_file = str(dist.parent / "LICENSE")
    assert checker.main(["check", str(dist), license_file]) == 0
    (dist / "workflow_ipc-0.1.0.tar.gz").unlink()
    assert checker.main(["check", str(dist), license_file]) == 1
    assert "ERROR: workflow_ipc: missing .tar.gz" in capsys.readouterr().err
