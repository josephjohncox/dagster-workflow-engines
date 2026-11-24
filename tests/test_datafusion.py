from dataclasses import replace

import pyarrow as pa
import pytest
from datafusion import SessionContext
from datafusion.substrait import Serde
from datafusion_workflows.runner import DataFusionRunner, Query, Stage, run_pipeline
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.messages import ConflictError


@pytest.fixture
def runner(tmp_path):
    return DataFusionRunner(
        Database(f"sqlite:///{tmp_path}/checkpoints.db"), LocalArtifactStore(tmp_path / "artifacts")
    )


@pytest.mark.parametrize("kind", ["sql", "substrait"])
def test_real_query_and_reopened_checkpoint(runner, kind):
    sql = "select cast(42 as bigint) as answer"
    query = (
        Query.sql(sql)
        if kind == "sql"
        else Query.substrait(Serde.serialize_bytes(sql, SessionContext()))
    )
    result = runner.run("request", query)
    assert runner.artifacts.read_table(result).to_pydict() == {"answer": [42]}
    reopened = DataFusionRunner(Database(runner.database.url), runner.artifacts)
    assert reopened.run("request", query) == result
    with pytest.raises(ConflictError):
        reopened.run("request", Query.sql("select 3"))


def test_stage_graph_and_input_bindings(runner):
    source = runner.artifacts.write_table(pa.table({"n": [1, 2, 3]}))
    stages = [
        Stage("total", Query.sql("select sum(n) as total from numbers"), {"numbers": "doubled"}),
        Stage("doubled", Query.sql("select n*2 as n from numbers"), {"numbers": source}),
    ]
    result = run_pipeline(runner, "pipeline", stages)
    assert runner.artifacts.read_table(result["total"]).to_pydict() == {"total": [12]}
    assert run_pipeline(runner, "pipeline", stages) == result
    with pytest.raises(ConflictError):
        run_pipeline(runner, "pipeline", [Stage("other", Query.sql("select 1"), {})])


def test_cycles_are_rejected_before_execution(runner):
    with pytest.raises(ValueError):
        run_pipeline(runner, "cycle", [Stage("x", Query.sql("select 1"), {"input": "x"})])


def test_version_and_corruption_fail_closed(runner):
    with pytest.raises(ValueError):
        runner.run("bad-version", replace(Query.sql("select 1"), engine_version="0.0"))
    result = runner.run("request", Query.sql("select 1"))
    result.local_path().write_bytes(b"corruption")
    with pytest.raises(ValueError, match="checksum"):
        runner.run("request", Query.sql("select 1"))
    with runner.database.transaction() as tx:
        tx.execute(
            "UPDATE datafusion_checkpoints SET result=? WHERE submission_key=?",
            ("not-json", "request"),
        )
    with pytest.raises(RuntimeError, match="checkpoint metadata"):
        runner.run("request", Query.sql("select 1"))


def test_empty_result_preserves_schema(runner):
    result = runner.run("empty", Query.sql("select cast(1 as bigint) as n where false"))
    table = runner.artifacts.read_table(result)
    assert table.num_rows == 0
    assert table.schema.names == ["n"]
    counted = runner.run(
        "empty-input", Query.sql("select count(*) as n from items"), {"items": result}
    )
    assert runner.artifacts.read_table(counted).to_pydict() == {"n": [0]}
