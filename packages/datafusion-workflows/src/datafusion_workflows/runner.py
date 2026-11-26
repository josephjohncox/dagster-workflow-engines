"""SQL and Substrait stages with immutable output checkpoints."""

import base64
import importlib.metadata
import json
import re
import time
from dataclasses import asdict, dataclass
from typing import Any

import pyarrow as pa
from datafusion import SessionContext
from datafusion.substrait import Consumer, Serde
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.authority import (
    bind_root,
    exclusive_root,
    prepare_publication,
    recheck_root,
    regular_file,
)
from workflow_ipc.database import Database, Session
from workflow_ipc.faults import fault_point
from workflow_ipc.messages import ConflictError, canonical_json, fingerprint
from workflow_ipc.migrations import Migration, Schema, migrate
from workflow_ipc.publications import (
    checkpoint_holder,
    ensure_artifact_registry,
    history_holder,
    lease_pending,
    legacy_holder,
    lock_artifact_publication,
    pin_in_transaction,
    register_published,
    release_pending_in_transaction,
)
from workflow_ipc.retention import RetentionExpired, is_expired_result

ENGINE_VERSION = importlib.metadata.version("datafusion")


def _create_checkpoints(tx: Session) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS datafusion_checkpoints (
        submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL, result TEXT
    )""")


def _record_checkpoint_inputs(tx: Session) -> None:
    tx.execute("ALTER TABLE datafusion_checkpoints ADD COLUMN inputs TEXT")
    tx.execute("ALTER TABLE datafusion_checkpoints ADD COLUMN completed_at DOUBLE PRECISION")


def _create_pipelines(tx: Session) -> None:
    tx.execute("""CREATE TABLE IF NOT EXISTS datafusion_pipelines (
        submission_key TEXT PRIMARY KEY, digest TEXT NOT NULL
    )""")


CHECKPOINTS_SCHEMA = Schema(
    "datafusion_workflows.checkpoints",
    (
        Migration(1, _create_checkpoints),
        Migration(2, _record_checkpoint_inputs),
    ),
)
PIPELINES_SCHEMA = Schema(
    "datafusion_workflows.pipelines",
    (Migration(1, _create_pipelines),),
)


def migrate_persistence(database: Database) -> dict[str, int]:
    """Upgrade checkpoint storage. Recovery tests can call this without running a query."""
    return {
        CHECKPOINTS_SCHEMA.namespace: migrate(database, CHECKPOINTS_SCHEMA),
        PIPELINES_SCHEMA.namespace: migrate(database, PIPELINES_SCHEMA),
    }


@dataclass(frozen=True)
class Query:
    kind: str
    definition: str
    engine_version: str = ENGINE_VERSION

    def __post_init__(self) -> None:
        if self.kind not in {"sql", "substrait"} or not self.definition:
            raise ValueError("Expected a nonempty SQL or Substrait definition")

    @classmethod
    def sql(cls, text: str) -> "Query":
        return cls("sql", text)

    @classmethod
    def substrait(cls, plan: bytes, *, engine_version: str = ENGINE_VERSION) -> "Query":
        return cls("substrait", base64.b64encode(plan).decode(), engine_version)

    def to_dict(self) -> dict:
        return asdict(self)


def _checkpoint_ref(body: str) -> ArtifactRef:
    if is_expired_result(body):
        raise RetentionExpired(
            "Checkpoint result expired; refusing to rerun the stage under the same key"
        )
    try:
        return ArtifactRef.from_dict(json.loads(body))
    except (ValueError, TypeError, KeyError) as exc:
        raise RuntimeError("Corrupt DataFusion checkpoint metadata") from exc


class DataFusionRunner:
    def __init__(self, database: Database, artifacts: LocalArtifactStore):
        self.database = database
        self.artifacts = artifacts
        migrate_persistence(database)
        ensure_artifact_registry(database)
        # An unbound store passed to the runner publishes through this registry.
        # A store already bound to another registry fails in bind_root.
        if artifacts.database is None:
            artifacts.database = database
        bind_root(database, artifacts.root)

    def run(
        self,
        submission_key: str,
        query: Query,
        inputs: dict[str, ArtifactRef] | None = None,
        *,
        retain_history: bool = False,
        history_scope: str | None = None,
    ) -> ArtifactRef:
        """Recompute interrupted queries; reuse only committed, checksum-valid outputs."""
        if not submission_key:
            raise ValueError("submission_key is required")
        if query.engine_version != ENGINE_VERSION:
            raise ValueError(
                f"Plan requires DataFusion {query.engine_version}, have {ENGINE_VERSION}"
            )
        inputs = inputs or {}
        if any(not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name) for name in inputs):
            raise ValueError("Table bindings must be simple SQL identifiers")
        request = {"query": asdict(query), "inputs": {k: asdict(v) for k, v in inputs.items()}}
        digest = fingerprint(request)
        inputs_json = canonical_json({key: asdict(value) for key, value in inputs.items()}).decode()
        with self.database.transaction() as tx:
            tx.execute(
                """INSERT INTO datafusion_checkpoints (submission_key, digest, inputs)
                VALUES (?, ?, ?)
                ON CONFLICT (submission_key) DO NOTHING""",
                (submission_key, digest, inputs_json),
            )
            row = tx.execute(
                "SELECT digest, result FROM datafusion_checkpoints WHERE submission_key=?",
                (submission_key,),
            ).fetchone()
        if row[0] != digest:
            raise ConflictError("DataFusion submission key reused with different input")
        if row[1] is not None:
            result = _checkpoint_ref(row[1])
            result.local_path()
            if retain_history:
                self._pin_history(submission_key, result, history_scope)
            return result

        fault_point("before_stage_compute")
        ctx = SessionContext()
        for name, reference in inputs.items():
            path = reference.local_path()
            if reference.format == "parquet":
                ctx.register_parquet(name, str(path))
            else:
                table = self.artifacts.read_table(reference)
                batches = table.to_batches() or [
                    pa.RecordBatch.from_pylist([], schema=table.schema)
                ]
                ctx.register_record_batches(name, [batches])
        if query.kind == "sql":
            dataframe = ctx.sql(query.definition)
        else:
            plan = Serde.deserialize_bytes(base64.b64decode(query.definition, validate=True))
            dataframe = ctx.create_dataframe_from_logical_plan(
                Consumer.from_substrait_plan(ctx, plan)
            )
        staged = self.artifacts.stage_batches(
            dataframe.schema(),
            (batch.to_pyarrow() for batch in dataframe.execute_stream()),
            database=self.database,
        )
        prepare_publication(self.database, self.artifacts.root, staged.sha256, staged.format)
        lease_pending(self.database, staged.path.name)
        try:
            # Compute may occur more than once under contention. Only one result is published.
            # The root flock is already held before the database publication lock.
            with exclusive_root(self.artifacts.root), self.database.transaction() as tx:
                lock_artifact_publication(tx)
                recheck_root(tx, self.artifacts.root, adopt=True)
                output = self.artifacts.publish(staged, database=self.database, bound=True)
                register_published(tx, output.sha256, output.format)
                release_pending_in_transaction(tx, staged.path.name)
                updated = tx.execute(
                    """UPDATE datafusion_checkpoints SET result=?, completed_at=?
                    WHERE submission_key=? AND digest=? AND result IS NULL""",
                    (
                        canonical_json(asdict(output)).decode(),
                        time.time(),
                        submission_key,
                        digest,
                    ),
                )
                if updated.rowcount:
                    pin_in_transaction(tx, output.sha256, checkpoint_holder(submission_key))
                    if retain_history:
                        pin_in_transaction(
                            tx,
                            output.sha256,
                            history_holder(submission_key, history_scope),
                            opaque=True,
                        )
                fault_point("after_artifact_before_checkpoint_commit")
                row = tx.execute(
                    "SELECT result FROM datafusion_checkpoints WHERE submission_key=?",
                    (submission_key,),
                ).fetchone()
                if not updated.rowcount and retain_history:
                    # This call lost the race and returns the winner's result, which
                    # the winner may have recorded without any history pin for this
                    # scope. Pin the returned result, not this call's own output,
                    # under the locks already held.
                    self._pin_history_in_transaction(
                        tx, submission_key, _checkpoint_ref(row[0]), history_scope
                    )
        finally:
            staged.path.unlink(missing_ok=True)
        fault_point("after_checkpoint_commit")
        result = _checkpoint_ref(row[0])
        result.local_path()
        return result

    def _pin_history(
        self, submission_key: str, result: ArtifactRef, history_scope: str | None
    ) -> None:
        """Record the native-history pin before the cached reference is returned."""
        with exclusive_root(self.artifacts.root), self.database.transaction() as tx:
            lock_artifact_publication(tx)
            recheck_root(tx, self.artifacts.root, adopt=True)
            self._pin_history_in_transaction(tx, submission_key, result, history_scope)

    def _pin_history_in_transaction(
        self,
        tx: Session,
        submission_key: str,
        result: ArtifactRef,
        history_scope: str | None,
    ) -> None:
        """Caller holds the root lock, the publication lock and a rechecked root."""
        existing = tx.execute(
            "SELECT format, unlinked_at FROM artifact_objects WHERE digest=?",
            (result.sha256,),
        ).fetchone()
        if existing is not None and existing[1] is not None:
            raise ValueError("Cannot pin a digest whose bytes were already unlinked")
        if existing is None:
            if not regular_file(self.artifacts.root / f"{result.sha256}.{result.format}"):
                raise ValueError("Cannot pin a digest whose bytes were already unlinked")
            register_published(tx, result.sha256, result.format)
            pin_in_transaction(tx, result.sha256, legacy_holder(result.sha256), opaque=True)
        pin_in_transaction(
            tx, result.sha256, history_holder(submission_key, history_scope), opaque=True
        )

    def run_request(
        self,
        request: dict[str, Any],
        *,
        retain_history: bool = False,
        history_scope: str | None = None,
    ) -> dict:
        return self.run(
            request["submission_key"],
            Query(**request["query"]),
            {k: ArtifactRef.from_dict(v) for k, v in request.get("inputs", {}).items()},
            retain_history=retain_history,
            history_scope=history_scope,
        ).to_dict()


@dataclass(frozen=True)
class Stage:
    name: str
    query: Query
    # A string names a previous stage; ArtifactRef binds a committed external input.
    inputs: dict[str, str | ArtifactRef]


def _input_body(value: str | ArtifactRef) -> str | dict:
    if isinstance(value, ArtifactRef):
        return asdict(value)
    return value


def run_pipeline(
    runner: DataFusionRunner, submission_key: str, stages: list[Stage]
) -> dict[str, ArtifactRef]:
    """Execute a stage DAG; validate the complete graph before executing any query."""
    by_name = {stage.name: stage for stage in stages}
    if len(by_name) != len(stages) or any(not name for name in by_name):
        raise ValueError("Stage names must be unique and nonempty")
    order: list[Stage] = []
    remaining = dict(by_name)
    while remaining:
        ready = [
            stage
            for stage in remaining.values()
            if all(
                not isinstance(v, str) or v in {s.name for s in order}
                for v in stage.inputs.values()
            )
        ]
        if not ready:
            raise ValueError("Stage graph contains a cycle or unknown dependency")
        for stage in sorted(ready, key=lambda s: s.name):
            order.append(stage)
            remaining.pop(stage.name)
    # Bind the entire graph to its caller key, so changing an early stage cannot
    # silently reuse a checkpoint from an older pipeline.
    graph = [
        {
            "name": s.name,
            "query": asdict(s.query),
            "inputs": {key: _input_body(value) for key, value in s.inputs.items()},
        }
        for s in order
    ]
    graph_digest = fingerprint(graph)
    with runner.database.transaction() as tx:
        tx.execute(
            """INSERT INTO datafusion_pipelines VALUES (?, ?)
            ON CONFLICT (submission_key) DO NOTHING""",
            (submission_key, graph_digest),
        )
        if (
            tx.execute(
                "SELECT digest FROM datafusion_pipelines WHERE submission_key=?", (submission_key,)
            ).fetchone()[0]
            != graph_digest
        ):
            raise ConflictError("Pipeline key reused with a different graph")
    outputs = {}
    for stage in order:
        bindings = {k: outputs[v] if isinstance(v, str) else v for k, v in stage.inputs.items()}
        key = fingerprint([submission_key, stage.name])
        outputs[stage.name] = runner.run(key, stage.query, bindings)
    return outputs
