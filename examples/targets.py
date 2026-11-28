"""Allowlist for reverse-trigger workers."""

from dagster_workflow_engines.triggers import Target

from examples.evaluation_job import evaluation_job
from examples.jobs import dynamic_job, static_job
from examples.release_gate_job import release_gate_job

TARGETS = {
    "static": Target(static_job, "examples"),
    "dynamic": Target(dynamic_job, "examples"),
    "evaluate": Target(evaluation_job, "examples"),
    "release_gate": Target(release_gate_job, "examples"),
}
