"""Optional Temporal wrappers for SQL or serialized-plan DataFusion stages."""

from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy


@activity.defn(name="datafusion.stage.v1")
def execute_stage(request: dict) -> dict:
    import os

    from workflow_ipc.artifacts import LocalArtifactStore
    from workflow_ipc.database import Database

    from datafusion_workflows.runner import DataFusionRunner

    runner = DataFusionRunner(
        Database(os.environ.get("DATAFUSION_DATABASE_URL", "sqlite:///.state/datafusion.db")),
        LocalArtifactStore(os.environ.get("DATAFUSION_ARTIFACT_ROOT", ".state/artifacts")),
    )
    return runner.run_request(request, retain_history=True, history_scope="temporal")


@workflow.defn(name="datafusion.stage.v1")
class DataFusionStageWorkflow:
    @workflow.run
    async def run(self, request: dict) -> dict:
        return await workflow.execute_activity(
            "datafusion.stage.v1",
            request,
            start_to_close_timeout=timedelta(hours=24),
            retry_policy=RetryPolicy(
                maximum_attempts=3, non_retryable_error_types=["ValueError", "ConflictError"]
            ),
        )
