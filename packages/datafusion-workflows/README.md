# datafusion-workflows

Python DataFusion workflows with SQL and serialized Substrait stage definitions,
immutable Arrow outputs, and persisted stage checkpoints. Independent of Dagster.

- `runner.Query`: SQL or version-bound Substrait.
- `runner.DataFusionRunner`: execute/checkpoint a stage with Arrow/Parquet inputs.
- `runner.Stage` and `run_pipeline`: a validated local stage DAG.
- `temporal.DataFusionStageWorkflow`: optional Temporal wrapper.
- `dbos.datafusion_stage`: optional DBOS wrapper.

Install the matching `temporal` or `dbos` extra for native wrappers. Both expose
the workflow name `datafusion.stage.v1`.

Checkpointing is per committed stage output, not mid-query. Interrupted queries
restart, and computations can repeat before one result wins publication. The
runner migrates its checkpoint tables on startup. Expired checkpoint results are
not recomputed. Plans require an exact DataFusion version and matching table
bindings. No portable UDF registry or distributed query scheduler is included.

See the repository's `docs/interfaces.md` and `docs/design.md`.
