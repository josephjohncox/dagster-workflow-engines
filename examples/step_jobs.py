"""Jobs for step-handoff mode with Dagster retaining graph scheduling."""

from dagster import job
from dagster_workflow_engines.adapters import durable_executor

from examples.jobs import double, emit, seed, total


@job(executor_def=durable_executor)
def step_job():
    double(seed())


@job(executor_def=durable_executor)
def dynamic_step_job():
    total(emit().map(double).collect())
