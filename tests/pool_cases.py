"""Reconstructable jobs whose steps share one pool under different handles."""

import os

from dagster import DynamicOut, DynamicOutput, graph, job, op

from tests.crashlib import barrier


@op
def label_left() -> str:
    return "left"


@op
def label_right() -> str:
    return "right"


@op(pool="only-one")
def shared(label: str) -> str:
    root = os.environ["POOL_BARRIER_DIR"]
    holders = os.path.join(root, "holders")
    os.makedirs(holders, exist_ok=True)
    token = os.path.join(holders, label)
    with open(token, "w", encoding="utf-8") as handle:
        handle.write(label)
    try:
        if len(os.listdir(holders)) > 1:
            with open(os.path.join(root, "OVERLAP"), "w", encoding="utf-8") as handle:
                handle.write("overlap")
        barrier(root, f"entered-{label}")
    finally:
        os.remove(token)
    return label


@job
def alias_pool_job():
    shared.alias("one")(label_left())
    shared.alias("two")(label_right())


@graph
def branch(label: str):
    return shared(label)


@job
def nested_pool_job():
    branch.alias("a")(label_left())
    branch.alias("b")(label_right())


@op(out=DynamicOut(str))
def emit_labels():
    yield DynamicOutput("dyn-a", mapping_key="a")
    yield DynamicOutput("dyn-b", mapping_key="b")


@op(pool="only-one")
def gated(label: str) -> str:
    return shared(label)


@job
def dynamic_pool_job():
    emit_labels().map(gated)
