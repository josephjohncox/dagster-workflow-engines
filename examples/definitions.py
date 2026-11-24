from dagster import Definitions

from examples.jobs import dynamic_job, empty_dynamic_job, retry_job, static_job

defs = Definitions(jobs=[static_job, dynamic_job, empty_dynamic_job, retry_job])
