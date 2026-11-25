"""Dagster run launcher, executor, and workflow-delegation resource."""

import logging

from dagster import Bool, Field, Int, StringSource, executor, resource
from dagster._core.execution.retries import RetryMode
from dagster._core.executor.step_delegating import (
    StepDelegatingExecutor,
    StepHandler,
    StepHandlerContext,
)
from dagster._core.executor.step_delegating.step_handler.base import CheckStepHealthResult
from dagster._core.launcher.base import (
    CheckRunHealthResult,
    LaunchRunContext,
    RunLauncher,
    WorkerStatus,
)
from dagster._serdes import ConfigurableClass, ConfigurableClassData, serialize_value
from workflow_ipc.database import Database

from dagster_workflow_engines.core import Bindings, Coordinator, Execution, Status, Submission
from dagster_workflow_engines.identity import (
    EngineIdentity,
    engine_identity,
    execution_id_for,
    submission_key,
)
from dagster_workflow_engines.runtime import run_request

logger = logging.getLogger(__name__)

CONFIG = {
    "backend": Field(str),
    "database_url": Field(StringSource),
    "address": Field(StringSource, default_value="localhost:7233"),
    "namespace": Field(str, default_value="default"),
    "dbos_database_url": Field(StringSource, default_value=""),
    "deployment": Field(str, default_value="local"),
    "queue": Field(str, default_value="dagster"),
    "temporal_tls": Field(Bool, default_value=False),
    "temporal_tls_ca_path": Field(StringSource, default_value=""),
    "temporal_tls_cert_path": Field(StringSource, default_value=""),
    "temporal_tls_key_path": Field(StringSource, default_value=""),
    "temporal_tls_domain": Field(StringSource, default_value=""),
    "temporal_tls_server_name": Field(StringSource, default_value=""),
    "temporal_api_key": Field(StringSource, default_value=""),
    "temporal_allow_insecure": Field(Bool, default_value=False),
    "dbos_sslmode": Field(StringSource, default_value=""),
    "dbos_sslrootcert": Field(StringSource, default_value=""),
    "dbos_sslcert": Field(StringSource, default_value=""),
    "dbos_sslkey": Field(StringSource, default_value=""),
}


def engine_identity_from_config(config: dict) -> EngineIdentity:
    if config["backend"] == "temporal":
        address = config.get("address", "localhost:7233")
        namespace = config.get("namespace", "default")
        return engine_identity(f"temporal:{address}/{namespace}")
    if config["backend"] == "dbos":
        return engine_identity(f"dbos:{config.get('deployment', 'local')}")
    raise ValueError("backend must be temporal or dbos")


def coordinator_from_config(config: dict) -> Coordinator:
    if config["backend"] == "temporal":
        from dagster_workflow_engines.temporal import TemporalEngine
        from dagster_workflow_engines.temporal_security import security_from_mapping

        engine = TemporalEngine(
            config.get("address", "localhost:7233"),
            config.get("namespace", "default"),
            security=security_from_mapping(config),
        )
    elif config["backend"] == "dbos":
        from dagster_workflow_engines.dbos import (
            DBOSEngine,
            postgres_ssl_options,
            queue_policy_from_mapping,
        )

        engine = DBOSEngine(
            config["dbos_database_url"],
            deployment=config.get("deployment", "local"),
            ssl=postgres_ssl_options(config),
            policy=queue_policy_from_mapping(config),
        )
    else:
        raise ValueError("backend must be temporal or dbos")
    return Coordinator(engine, Bindings(Database(config["database_url"])))


class DurableRunLauncher(RunLauncher, ConfigurableClass):
    def __init__(self, inst_data=None, **config):
        self._inst_data = inst_data
        self.config = config
        self._coordinator = None

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls):
        return CONFIG

    @classmethod
    def from_config_value(cls, inst_data, config_value):
        return cls(inst_data=inst_data, **config_value)

    @property
    def coordinator(self) -> Coordinator:
        if self._coordinator is None:
            self._coordinator = coordinator_from_config(self.config)
        return self._coordinator

    def launch_run(self, context: LaunchRunContext) -> None:
        run = context.dagster_run
        submission = Submission(
            "dagster.pushdown.v1",
            run_request(self._instance, run.run_id),
            self.config.get("queue", "dagster"),
        )
        key = f"dagster:run:{run.run_id}"
        # Persist the intent before constructing a network client. An ambiguous
        # start response must not make Dagster mark an accepted external run failed.
        bindings = Bindings(Database(self.config["database_url"]))
        execution = bindings.reserve(
            engine_identity_from_config(self.config), key, submission
        ).execution
        try:
            self._instance.add_run_tags(
                run.run_id, {"durable/execution_id": execution.execution_id}
            )
            self.coordinator.submit(key, submission)
        except Exception as error:
            logger.warning(
                "Durable binding %s awaits reconciliation after %s",
                execution.execution_id,
                type(error).__name__,
            )

    def _execution(self, run_id: str) -> Execution:
        key = submission_key(f"dagster:run:{run_id}")
        engine = engine_identity_from_config(self.config)
        return Execution(engine, key, execution_id_for(engine, key))

    def terminate(self, run_id: str) -> bool:
        self.coordinator.cancel(self._execution(run_id))
        return True

    @property
    def supports_check_run_worker_health(self) -> bool:
        return True

    def check_run_worker_health(self, run) -> CheckRunHealthResult:
        try:
            status = self.coordinator.status(self._execution(run.run_id))
        except Exception:
            return CheckRunHealthResult(WorkerStatus.UNKNOWN, "Backend unavailable", transient=True)
        worker = {
            Status.PENDING: WorkerStatus.RUNNING,
            Status.RUNNING: WorkerStatus.RUNNING,
            Status.SUCCEEDED: WorkerStatus.SUCCESS,
            Status.FAILED: WorkerStatus.FAILED,
            Status.CANCELED: WorkerStatus.FAILED,
            Status.UNKNOWN: WorkerStatus.UNKNOWN,
        }[status]
        return CheckRunHealthResult(worker, run_worker_id=self._execution(run.run_id).execution_id)

    def dispose(self) -> None:
        if self._coordinator is not None:
            close = getattr(self._coordinator.engine, "close", None)
            if close:
                close()


class DurableStepHandler(StepHandler):
    def __init__(self, coordinator: Coordinator, queue: str):
        self.coordinator = coordinator
        self.queue = queue

    @property
    def name(self) -> str:
        return "durable-workflow"

    def _request(self, context: StepHandlerContext):
        args = context.execute_step_args
        if not args.step_keys_to_execute or len(args.step_keys_to_execute) != 1:
            raise ValueError("A handoff must select exactly one step")
        key = args.step_keys_to_execute[0]
        attempt = (
            args.known_state.get_retry_state().get_attempt_count(key) if args.known_state else 0
        )
        submission_key = f"dagster:step:{args.run_id}:{key}:{attempt}"
        # Keep the persisted envelope stable across upgrades: adding derived
        # identity fields would conflict with an already-reserved legacy key.
        return submission_key, Submission(
            "dagster.step.v1", {"args": serialize_value(args)}, self.queue
        )

    def launch_step(self, step_handler_context):
        key, submission = self._request(step_handler_context)
        execution = self.coordinator.submit(key, submission)
        yield step_handler_context.instance.report_engine_event(
            f"Attached to durable step {execution.execution_id}", step_handler_context.dagster_run
        )

    def check_step_health(self, step_handler_context):
        key, submission = self._request(step_handler_context)
        # Reattach if a run worker died before recording the submission response.
        execution = self.coordinator.submit(key, submission)
        status = self.coordinator.status(execution)
        if status in {Status.FAILED, Status.CANCELED}:
            return CheckStepHealthResult.unhealthy(f"Durable step is {status}")
        return CheckStepHealthResult.healthy()

    def terminate_step(self, step_handler_context):
        key, submission = self._request(step_handler_context)
        self.coordinator.cancel(self.coordinator.submit(key, submission))
        yield step_handler_context.instance.report_engine_event(
            "Requested durable step cancellation", step_handler_context.dagster_run
        )


class DurableStepExecutor(StepDelegatingExecutor):
    def __init__(self, coordinator: Coordinator, queue: str, max_concurrent: int):
        self.coordinator = coordinator
        super().__init__(
            DurableStepHandler(coordinator, queue),
            RetryMode.ENABLED,
            max_concurrent=max_concurrent,
            sleep_seconds=0.2,
        )

    def execute(self, plan_context, execution_plan):
        try:
            yield from super().execute(plan_context, execution_plan)
        finally:
            self.coordinator.close()


@executor(
    name="durable",
    config_schema={**CONFIG, "max_concurrent": Field(Int, default_value=16)},
)
def durable_executor(init_context):
    config = init_context.executor_config
    coordinator = coordinator_from_config(config)
    return DurableStepExecutor(coordinator, config["queue"], config["max_concurrent"])


@resource(config_schema=CONFIG)
def durable_workflows(init_context):
    coordinator = coordinator_from_config(init_context.resource_config)
    try:
        yield coordinator
    finally:
        close = getattr(coordinator.engine, "close", None)
        if close:
            close()
