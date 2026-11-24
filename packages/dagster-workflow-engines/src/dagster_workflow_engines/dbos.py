"""DBOS client adapter. Import this module only with the dbos extra installed."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from dbos import DBOSClient

from dagster_workflow_engines.core import Status, Submission

_SSL_KEYS = ("sslmode", "sslrootcert", "sslcert", "sslkey", "sslpassword", "sslcrl")

# Reverse waits hold a DBOS queue slot until Dagster finishes. Pushdown and
# steps need a different finite queue or those parents starve their own work.
# Callers that name some other queue keep that name; unknown workflows are
# never moved.
CONTROL_WORKFLOWS = frozenset({"dagster.trigger.v1"})
COMPUTE_WORKFLOWS = frozenset({"dagster.pushdown.v1", "dagster.step.v1", "datafusion.stage.v1"})
DEFAULT_QUEUE_CONCURRENCY = 16
DEFAULT_MAX_EXECUTOR_THREADS = 16
_CONTROL_SUFFIX = "__control"


def postgres_ssl_options(config: Mapping[str, Any]) -> dict[str, str]:
    """Read libpq SSL settings from adapter config without logging them."""

    mapping = {
        "sslmode": config.get("dbos_sslmode", ""),
        "sslrootcert": config.get("dbos_sslrootcert", ""),
        "sslcert": config.get("dbos_sslcert", ""),
        "sslkey": config.get("dbos_sslkey", ""),
    }
    return {key: str(value) for key, value in mapping.items() if value}


def apply_postgres_ssl(url: str, options: Mapping[str, str] | None = None) -> str:
    """Preserve an existing URL and merge explicit PostgreSQL SSL parameters.

    SQLite URLs are unchanged. PostgreSQL query parameters already present,
    including ``sslmode`` and certificate paths, are not stripped.
    """

    if not url or url.startswith("sqlite"):
        if any((options or {}).values()):
            raise ValueError("PostgreSQL SSL options require a PostgreSQL system database URL")
        return url
    import sqlalchemy as sa

    parsed = sa.make_url(url)
    query = dict(parsed.query)
    for key, value in (options or {}).items():
        if key not in _SSL_KEYS:
            raise ValueError(f"Unsupported PostgreSQL SSL option: {key}")
        if value:
            query[key] = value
    return parsed.set(query=query).render_as_string(hide_password=False)


def _positive_int(value: Any, default: int, name: str) -> int:
    if value is None or value == "":
        return default
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if number < 1:
        raise ValueError(f"{name} must be a positive integer")
    return number


@dataclass(frozen=True)
class DBOSQueuePolicy:
    """Where the built-in workflows run, and the worker bounds that match.

    ``Submission.queue`` is the queue the caller asked for. When that name is
    this policy's compute queue or control queue, trigger workflows are
    enqueued on the control queue and compute workflows on the compute queue.
    Any other requested name is passed through, including unknown workflows.
    A direct ``DBOSEngine`` constructed without a policy also passes every
    name through, so existing single-queue SDK tests keep their queue.
    """

    compute_queue: str
    control_queue: str
    compute_concurrency: int = DEFAULT_QUEUE_CONCURRENCY
    control_concurrency: int = DEFAULT_QUEUE_CONCURRENCY
    max_executor_threads: int = DEFAULT_MAX_EXECUTOR_THREADS

    def __post_init__(self) -> None:
        if not self.compute_queue or not self.control_queue:
            raise ValueError("DBOS compute and control queues are required")
        if self.compute_queue == self.control_queue:
            raise ValueError("DBOS control and compute queues must be different")
        for name, value in (
            ("compute_concurrency", self.compute_concurrency),
            ("control_concurrency", self.control_concurrency),
            ("max_executor_threads", self.max_executor_threads),
        ):
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"{name} must be a positive integer")

    def routed_queue(self, workflow: str, requested: str) -> str:
        if requested not in {self.compute_queue, self.control_queue}:
            return requested
        if workflow in CONTROL_WORKFLOWS:
            return self.control_queue
        if workflow in COMPUTE_WORKFLOWS:
            return self.compute_queue
        return requested

    def public_dict(self) -> dict[str, Any]:
        """Names and bounds only. Database URLs and credentials are not included."""

        return {
            "compute_queue": self.compute_queue,
            "control_queue": self.control_queue,
            "compute_concurrency": self.compute_concurrency,
            "control_concurrency": self.control_concurrency,
            "max_executor_threads": self.max_executor_threads,
            "control_workflows": sorted(CONTROL_WORKFLOWS),
            "compute_workflows": sorted(COMPUTE_WORKFLOWS),
            "explicit_foreign_queue": "honored",
        }


def apply_executor_admission(policy: DBOSQueuePolicy) -> int:
    """Leave one executor thread free of in-process pool waits.

    A one-thread executor gets a zero waiter budget: contested claims return
    ``PoolBusy`` and the workflow retries them. The thread is never parked
    inside admission, so a recovered holder can still run.
    """
    from dagster_workflow_engines.runtime import set_blocking_pool_waiters

    budget = policy.max_executor_threads - 1
    set_blocking_pool_waiters(budget)
    return budget


def queue_policy_from_mapping(config: Mapping[str, Any] | None = None) -> DBOSQueuePolicy:
    """Build the control/compute policy from worker or launcher config.

    The compute queue is ``queue`` (the historical single queue, default
    ``dagster``). The control queue defaults to that name plus ``__control``.
    ``DBOS_CONTROL_QUEUE``, ``DBOS_COMPUTE_CONCURRENCY``,
    ``DBOS_CONTROL_CONCURRENCY``, and ``DBOS_MAX_EXECUTOR_THREADS`` override
    when the mapping does not already set them. The same environment must be
    visible to the worker process and to clients that should follow it.
    """

    values = dict(config or {})
    compute = str(values.get("queue") or "dagster")
    control = str(values.get("dbos_control_queue") or os.getenv("DBOS_CONTROL_QUEUE") or "")
    if not control:
        control = f"{compute}{_CONTROL_SUFFIX}"
    return DBOSQueuePolicy(
        compute_queue=compute,
        control_queue=control,
        compute_concurrency=_positive_int(
            values.get("dbos_compute_concurrency", os.getenv("DBOS_COMPUTE_CONCURRENCY")),
            DEFAULT_QUEUE_CONCURRENCY,
            "dbos_compute_concurrency",
        ),
        control_concurrency=_positive_int(
            values.get("dbos_control_concurrency", os.getenv("DBOS_CONTROL_CONCURRENCY")),
            DEFAULT_QUEUE_CONCURRENCY,
            "dbos_control_concurrency",
        ),
        max_executor_threads=_positive_int(
            values.get("dbos_max_executor_threads", os.getenv("DBOS_MAX_EXECUTOR_THREADS")),
            DEFAULT_MAX_EXECUTOR_THREADS,
            "dbos_max_executor_threads",
        ),
    )


def register_dbos_queues(policy: DBOSQueuePolicy) -> None:
    """Register the built-in control and compute queues on the launched DBOS process."""

    from dbos import DBOS

    DBOS.register_queue(policy.compute_queue, global_concurrency=policy.compute_concurrency)
    DBOS.register_queue(policy.control_queue, global_concurrency=policy.control_concurrency)


class DBOSEngine:
    def __init__(
        self,
        system_database_url: str,
        *,
        deployment: str,
        ssl: Mapping[str, str] | None = None,
        policy: DBOSQueuePolicy | None = None,
    ):
        if not deployment:
            raise ValueError("A stable DBOS deployment identity is required")
        # Do not put a password-bearing database URL into persisted execution identities.
        self.identity = f"dbos:{deployment}"
        self.policy = policy
        self.client = DBOSClient(system_database_url=apply_postgres_ssl(system_database_url, ssl))

    def submit(self, execution_id: str, submission: Submission) -> None:
        queue_name = submission.queue
        if self.policy is not None:
            queue_name = self.policy.routed_queue(submission.workflow, submission.queue)
        self.client.enqueue(
            {
                "workflow_name": submission.workflow,
                "queue_name": queue_name,
                "workflow_id": execution_id,
                "workflow_id_reuse_policy": "return-existing",
            },
            submission.payload,
        )

    def status(self, execution_id: str) -> Status:
        state = self.client.retrieve_workflow(execution_id).get_status().status
        return {
            "ENQUEUED": Status.PENDING,
            "DELAYED": Status.PENDING,
            "PENDING": Status.RUNNING,
            "SUCCESS": Status.SUCCEEDED,
            "ERROR": Status.FAILED,
            "CANCELLED": Status.CANCELED,
            "RETRIES_EXCEEDED": Status.FAILED,
        }.get(state, Status.UNKNOWN)

    def result(self, execution_id: str) -> Any:
        return self.client.retrieve_workflow(execution_id).get_result()

    def cancel(self, execution_id: str) -> None:
        self.client.cancel_workflow(execution_id, cancel_children=True)

    def close(self) -> None:
        self.client.destroy()
