"""Reconstructable jobs whose effects are observable across a killed worker."""

import os
from pathlib import Path

from dagster import DynamicOut, DynamicOutput, IOManager, Out, io_manager, job, op


def _bump(path: Path) -> int:
    current = int(path.read_text()) if path.exists() else 0
    updated = current + 1
    temporary = path.with_suffix(".pending")
    temporary.write_text(str(updated))
    os.replace(temporary, path)
    return updated


@op
def counted() -> int:
    return _bump(Path(os.environ["CRASH_EFFECT_PATH"]))


class BarrierIO(IOManager):
    """Write the value, then optionally block before Dagster records success."""

    def handle_output(self, context, obj) -> None:
        del context
        path = Path(os.environ["CRASH_PARTIAL_PATH"])
        temporary = path.with_suffix(".pending")
        temporary.write_text(repr(obj))
        os.replace(temporary, path)
        name = os.environ.get("CRASH_PARTIAL_BARRIER")
        if name:
            from tests.crashlib import barrier

            barrier(os.environ["CRASH_BARRIER_DIR"], name)

    def load_input(self, context):
        del context
        return int(Path(os.environ["CRASH_PARTIAL_PATH"]).read_text())


@io_manager
def barrier_io(_):
    return BarrierIO()


@op(out=Out(int, io_manager_key="barrier_io"))
def partial_source() -> int:
    return _bump(Path(os.environ["CRASH_EFFECT_PATH"]))


@op
def partial_sink(value: int) -> int:
    _bump(Path(os.environ["CRASH_SINK_PATH"]))
    return value


@job(resource_defs={"barrier_io": barrier_io})
def partial_job():
    partial_sink(partial_source())


@op
def first() -> int:
    return 1


@op
def second(value: int) -> int:
    return value + 1


@op
def third(value: int) -> int:
    return value + 1


@job
def three_step_job():
    third(second(first()))


@op(pool="only-one")
def left() -> str:
    from tests.crashlib import barrier

    root = os.environ["POOL_BARRIER_DIR"]
    barrier(root, "entered-left")
    return "left"


@op(pool="only-one")
def right() -> str:
    from tests.crashlib import barrier

    root = os.environ["POOL_BARRIER_DIR"]
    barrier(root, "entered-right")
    return "right"


@job
def pooled_job():
    left()
    right()


@op(out=DynamicOut(int))
def fanout():
    for index in range(40):
        yield DynamicOutput(index, mapping_key=f"{index:02d}")


@op
def echo(value: int) -> int:
    return value


@op
def summed(values: list[int]) -> int:
    return sum(values)


@job
def fanout_job():
    summed(fanout().map(echo).collect())
