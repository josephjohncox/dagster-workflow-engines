"""Verify packaging only; these tests do not establish runtime support."""

import importlib
import importlib.metadata
import subprocess
import sys

import pytest

PACKAGES = [
    ("dagster-workflow-engines", "dagster_workflow_engines"),
    ("workflow-ipc", "workflow_ipc"),
    ("datafusion-workflows", "datafusion_workflows"),
]


@pytest.mark.parametrize(("distribution", "module_name"), PACKAGES)
def test_distribution_version_matches_module(distribution: str, module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert module.__version__ == importlib.metadata.version(distribution)


@pytest.mark.parametrize("module_name", [module_name for _, module_name in PACKAGES])
def test_package_import_does_not_load_runtime_sdks(module_name: str) -> None:
    # Separate interpreters keep test order and pytest plugins from hiding eager imports.
    code = f"""
import importlib
import sys

importlib.import_module({module_name!r})
runtime_modules = {{"dagster", "temporalio", "dbos", "pyarrow", "datafusion"}}
assert not runtime_modules.intersection(sys.modules), runtime_modules.intersection(sys.modules)
"""
    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_workflow_backends_are_optional_extras() -> None:
    metadata = importlib.metadata.metadata("dagster-workflow-engines")
    assert {"temporal", "dbos"} <= set(metadata.get_all("Provides-Extra") or [])
    requirements = metadata.get_all("Requires-Dist") or []
    for backend in ("temporalio", "dbos"):
        matches = [requirement for requirement in requirements if requirement.startswith(backend)]
        assert matches, f"Missing optional dependency: {backend}"
        assert all("extra ==" in requirement for requirement in matches)
