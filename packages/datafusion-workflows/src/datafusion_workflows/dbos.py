"""Optional DBOS wrapper for SQL or serialized-plan DataFusion stages."""

from dbos import DBOS


@DBOS.step(name="datafusion.stage.v1")
def execute_stage(request: dict) -> dict:
    # Configuration and DataFusion execution happen inside a recorded step.
    import os

    from workflow_ipc.artifacts import LocalArtifactStore
    from workflow_ipc.database import Database

    from datafusion_workflows.runner import DataFusionRunner

    runner = DataFusionRunner(
        Database(os.environ.get("DATAFUSION_DATABASE_URL", "sqlite:///.state/datafusion.db")),
        LocalArtifactStore(os.environ.get("DATAFUSION_ARTIFACT_ROOT", ".state/artifacts")),
    )
    return runner.run_request(request, retain_history=True, history_scope="dbos")


@DBOS.workflow(name="datafusion.stage.v1")
def datafusion_stage(request: dict) -> dict:
    return execute_stage(request)
