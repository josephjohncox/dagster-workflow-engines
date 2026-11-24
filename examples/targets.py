"""Allowlist for reverse-trigger workers."""

from dagster_workflow_engines.triggers import Target

from examples.jobs import dynamic_job, static_job

TARGETS = {
    "static": Target(static_job, "examples"),
    "dynamic": Target(dynamic_job, "examples"),
}
