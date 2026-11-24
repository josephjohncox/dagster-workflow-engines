"""Reconstructable jobs for the Temporal heartbeat regression."""

import os
import time

from dagster import job, op


@op
def sleep_once() -> int:
    time.sleep(float(os.environ["HEARTBEAT_SLEEP_SECONDS"]))
    return 1


@job
def sleep_job():
    sleep_once()


@op
def sleep_left() -> int:
    time.sleep(float(os.environ["HEARTBEAT_SLEEP_SECONDS"]))
    return 1


@op
def sleep_right() -> int:
    time.sleep(float(os.environ["HEARTBEAT_SLEEP_SECONDS"]))
    return 2


@job
def sleep_pair_job():
    sleep_left()
    sleep_right()


@op(pool="contention-pool")
def hold_one() -> int:
    time.sleep(float(os.environ["POOL_HOLD_SECONDS"]))
    return 1


@op(pool="contention-pool")
def hold_two() -> int:
    time.sleep(float(os.environ["POOL_HOLD_SECONDS"]))
    return 2


@op(pool="contention-pool")
def hold_three() -> int:
    time.sleep(float(os.environ["POOL_HOLD_SECONDS"]))
    return 3


@job
def three_pool_job():
    hold_one()
    hold_two()
    hold_three()


@op(pool="heartbeat-pool")
def pooled_once() -> int:
    return 1


@job
def heartbeat_pool_job():
    pooled_once()
