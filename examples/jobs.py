"""Small reconstructable jobs used by examples and cross-process integration tests."""

from dagster import DynamicOut, DynamicOutput, Out, RetryRequested, job, op


@op
def seed() -> int:
    return 3


@op
def double(n: int) -> int:
    return n * 2


@op(out=DynamicOut(int))
def emit():
    yield DynamicOutput(1, mapping_key="a")
    yield DynamicOutput(2, mapping_key="b")


@op
def total(values: list[int]) -> int:
    return sum(values)


@job
def static_job():
    double(seed())


@job
def dynamic_job():
    total(emit().map(double).collect())


@op
def retriable(context) -> int:
    if context.retry_number == 0:
        raise RetryRequested(max_retries=1, seconds_to_wait=0.1)
    return 1


@job
def retry_job():
    retriable()


@op(out=DynamicOut(int))
def empty():
    yield from ()


@job
def empty_dynamic_job():
    total(empty().map(double).collect())


@op(out=Out(int, is_required=False))
def optional():
    yield from ()


@job
def optional_job():
    double(optional())


@op
def slow_seed() -> int:
    import time

    time.sleep(3)
    return 3


@job
def slow_job():
    double(slow_seed())
