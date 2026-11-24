"""Bounds and compatibility checks for durable Dagster orchestration.

``ORCHESTRATION_CODE_VERSION`` is the worker contract recorded into continued
workflow input. A missing version on a first attempt means this worker's
version. A different recorded version is an incompatible replay and fails
before further graph commands run. Callers cannot use the field to skip pool,
payload, or code-origin checks.
"""

from dagster._core.code_pointer import FileCodePointer, ModuleCodePointer, PackageCodePointer

ORCHESTRATION_CODE_VERSION = "dagster-workflow-engines.orchestration/1"
MAX_FRONTIER_STEPS = 32
MAX_STEP_PAYLOAD_BYTES = 1_048_576
# One frontier reply is itself an engine payload. It may not exceed one step.
MAX_FRONTIER_REPLY_BYTES = MAX_STEP_PAYLOAD_BYTES
MAX_HISTORY_TICKS = 2
# Overflow past the in-process waiter bound waits in the engine, not on a thread.
# Exponential backoff caps the recorded sleeps; this is the longest that wait may last.
MAX_POOL_WAIT_SECONDS = 30 * 60
_SUPPORTED_CODE_POINTERS = (ModuleCodePointer, FileCodePointer, PackageCodePointer)


class UnsupportedExecution(ValueError):
    """The run asks for semantics this adapter will not pretend to provide."""


def require_code_version(recorded: str | None, *, worker: str = ORCHESTRATION_CODE_VERSION) -> str:
    if recorded is None or recorded == "":
        return worker
    if recorded != worker:
        raise UnsupportedExecution(
            "Incompatible orchestration replay: "
            f"history code version {recorded!r}, worker supports {worker!r}"
        )
    return recorded


def assert_supported_code(run) -> None:
    if getattr(run, "has_repository_load_data", False):
        raise UnsupportedExecution(
            "Repository load data is not supported by orchestration code "
            f"{ORCHESTRATION_CODE_VERSION}"
        )
    origin = run.job_code_origin
    if origin is None:
        raise UnsupportedExecution("A persisted Dagster run with a Python code origin is required")
    pointer = origin.repository_origin.code_pointer
    if not isinstance(pointer, _SUPPORTED_CODE_POINTERS):
        raise UnsupportedExecution(
            f"Heterogeneous code origin {type(pointer).__name__} is not supported; "
            "this adapter runs one reconstructable Python code location per run"
        )


def step_concurrency_pool(step) -> str | None:
    """Pool Dagster will enforce for one execution step.

    A modern ``pool`` wins over the legacy ``dagster/concurrency_key`` tag.
    The key is the resolved step handle, not the op definition name, so aliases
    and nested graphs do not collapse onto one definition.
    """
    pool = getattr(step, "pool", None)
    if pool:
        return str(pool)
    tags = getattr(step, "tags", None) or {}
    legacy = tags.get("dagster/concurrency_key")
    return str(legacy) if legacy else None


def pools_for_plan(plan) -> dict[str, str]:
    """Map each planned step key to its pool. Empty when the plan declares none."""
    found: dict[str, str] = {}
    for step in plan.get_all_steps_in_topo_order():
        pool = step_concurrency_pool(step)
        if pool:
            found[step.key] = pool
    return found


def node_pools(definition) -> dict[str, str]:
    """Definition-level pools. Execution uses ``pools_for_plan`` instead.

    Kept so callers that only have a definition can still see directly declared
    op pools. Aliases and nested step handles are not visible here.
    """
    pools: dict[str, str] = {}
    for node in definition.all_node_defs:
        pool = getattr(node, "pool", None)
        if pool:
            pools[node.name] = pool
    return pools


def assert_pools_enforceable(instance, pools: dict[str, str]) -> None:
    """Reject pooled work when this process cannot take global slots.

    Supported storages are enforced later by claiming the step's pool around
    execution. Declared pools are never treated as unlimited by omission.
    """
    if not pools:
        return
    storage = instance.event_log_storage
    if not getattr(storage, "supports_global_concurrency_limits", False):
        names = ", ".join(f"{node}={pool}" for node, pool in sorted(pools.items()))
        raise UnsupportedExecution(
            "Concurrency pools cannot be enforced by this instance's event log "
            f"({names}). Configure global concurrency limits or remove pools "
            "before starting the run."
        )


def step_node_name(step_key: str) -> str:
    return step_key.split("[", 1)[0]
