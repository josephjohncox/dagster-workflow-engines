from dagster import DagsterInstance
from dagster._core.launcher.base import LaunchRunContext
from dagster_workflow_engines.adapters import DurableRunLauncher, engine_identity_from_config
from dagster_workflow_engines.core import Bindings, Coordinator, Status
from dagster_workflow_engines.reconcile import reconcile_runs
from dagster_workflow_engines.runtime import prepare_job
from workflow_ipc.database import Database

from examples.jobs import static_job
from tests.test_core import MemoryEngine


def test_lost_start_response_retains_intent_without_failing_dagster(tmp_path):
    config = {"backend": "temporal", "database_url": f"sqlite:///{tmp_path}/bindings.db"}
    engine = MemoryEngine()
    engine.identity = engine_identity_from_config(config)
    coordinator = Coordinator(engine, Bindings(Database(config["database_url"])))
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        launcher = DurableRunLauncher(**config)
        launcher.register_instance(instance)
        launcher._coordinator = coordinator
        run = prepare_job(instance, static_job)
        engine.lose_response = True
        launcher.launch_run(LaunchRunContext(run, None))
        current = instance.get_run_by_id(run.run_id)
        assert current is not None and not current.is_finished
        assert len(engine.executions) == 1
        execution_id = next(iter(engine.executions))
        engine.executions[execution_id] = Status.SUCCEEDED
        reconcile_runs(coordinator)
        finished = instance.get_run_by_id(run.run_id)
        assert finished is not None and finished.is_success
        assert len(engine.executions) == 1
        launcher.dispose()
