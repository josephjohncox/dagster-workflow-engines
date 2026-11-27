from dagster import Definitions

from examples.evaluation_job import evaluation_job
from examples.jobs import dynamic_job, empty_dynamic_job, retry_job, static_job

defs = Definitions(jobs=[static_job, dynamic_job, empty_dynamic_job, retry_job, evaluation_job])
