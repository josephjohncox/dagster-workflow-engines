# Run the local examples

Use the repository root as the working directory. Run `mise install` and
`mise run setup` first. Export the same variables in every terminal used below.

## 1. Configure storage

```sh
export DAGSTER_HOME="$PWD/.state/dagster"
export WORKFLOW_DATABASE_URL="sqlite:///$PWD/.state/bindings.db"
export TEMPORAL_ADDRESS="localhost:7233"
export TEMPORAL_NAMESPACE="default"
export WORKFLOW_DEPLOYMENT="local"
export DBOS_DATABASE_URL="postgresql+psycopg://workflow:workflow@localhost:5432/workflows"
export DATAFUSION_DATABASE_URL="sqlite:///$PWD/.state/datafusion.db"
export DATAFUSION_ARTIFACT_ROOT="$PWD/.state/artifacts"
mkdir -p "$DAGSTER_HOME"
```

`.env.example` lists these variables, but tools do not automatically source it.
Use absolute paths for storage shared between processes.

## 2. Start the backend

For Temporal:

```sh
cp examples/dagster-temporal.yaml "$DAGSTER_HOME/dagster.yaml"
mise run dev:temporal
```

Leave that terminal running. The Temporal development database lives under
`.state/`, not just in memory.

For DBOS, start Docker, then run:

```sh
cp examples/dagster-dbos.yaml "$DAGSTER_HOME/dagster.yaml"
mise run dev:postgres
```

The Compose service binds PostgreSQL to localhost and uses development credentials.
Do not switch an active Dagster instance between backends. Use a separate
`DAGSTER_HOME` and bindings database to compare live deployments.

## 3. Start the worker

In another terminal with the same exported variables, choose one:

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m dagster_workflow_engines worker --backend temporal --targets-module examples.targets --datafusion
```

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m dagster_workflow_engines worker --backend dbos --targets-module examples.targets --datafusion
```

Workers register pushdown, step, reverse-trigger, and DataFusion workflows.
They reconcile every five seconds. The target allowlist is operator
configuration; messages cannot select arbitrary Python imports. The DBOS
worker also registers a separate control queue for reverse waits so those
parents cannot occupy every compute slot. See [DBOS queue and executor
bounds](dbos-configuration.md).

## 4. Start Dagster

In another terminal with the same environment:

```sh
mise exec -- uv run --all-packages --all-extras --locked dagster dev -w examples/workspace.yaml
```

The workspace contains static, dynamic, empty-dynamic, and retry jobs. UI launches
use the configured durable launcher.

## 5. Submit work

Replace `temporal` with `dbos` for DBOS.

Dynamic whole-job pushdown:

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit pushdown --backend temporal --key demo-dynamic-1 --dynamic --wait
```

A durable workflow that triggers Dagster and waits for completion:

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit trigger --backend temporal --key demo-trigger-1 --wait --cancel-on-parent
```

Dagster's daemon must run to drain the normal run queue. Omit `--wait` for
launch-only operation.

DataFusion SQL:

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit datafusion --backend temporal --key demo-sql-1 --wait
```

DataFusion serialized Substrait:

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit datafusion --backend temporal --key demo-plan-1 --substrait --wait
```

The result reference points to a committed Arrow file with `answer = 42`.
Repeat identical input with the same key to reattach. Use a new key for new work.

## Individual-step handoff

Use a normal Dagster launcher with a job configured with `durable_executor`, as
in `examples/step_jobs.py`. Supply execution config:

```yaml
execution:
  config:
    backend: temporal
    database_url: "sqlite:////absolute/path/to/.state/bindings.db"
    address: "localhost:7233"
    queue: dagster
    max_concurrent: 16
```

For DBOS, set `backend: dbos`, `dbos_database_url`, and `deployment: local`.
The same worker handles step workflows. `queue` is the compute queue. Reverse
waits are routed to `{queue}__control` unless `DBOS_CONTROL_QUEUE` names
another queue. Dagster retains graph scheduling; external completion does not
resume a crashed Dagster run worker automatically.

PostgreSQL TLS belongs on the DBOS URL, for example `sslmode=verify-full` and
`sslrootcert`. Optional `DBOS_SSLMODE`, `DBOS_SSLROOTCERT`, `DBOS_SSLCERT`, and
`DBOS_SSLKEY` values are merged into that URL. Do not put the database password
in the deployment name.

Remote Temporal targets need `TEMPORAL_TLS`, `TEMPORAL_API_KEY`, and/or
`TEMPORAL_TLS_CA_PATH`, `TEMPORAL_TLS_CERT_PATH`, and `TEMPORAL_TLS_KEY_PATH`.
`TEMPORAL_ALLOW_INSECURE=1` is the explicit plaintext opt-in. Leave those unset
for the local development server.

## One-shot reconciliation

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m dagster_workflow_engines reconcile --backend temporal --targets-module examples.targets
```

## Verification and shutdown

```sh
mise run check
mise run test:local
```

The local task deliberately clears inherited PostgreSQL test URLs and selects
`not postgres`, so DBOS uses SQLite. It does not replace the PostgreSQL lane.

For PostgreSQL, with Docker running:

```sh
mise run dev:postgres
mise run test:postgres
```

That default database is the plain compose server. It has no TLS listener.
`mise run test:postgres` therefore does not select tests marked `verify_full`.
Those tests still assert `sslmode=verify-full` when the file is run directly
against a caller-supplied URL. They are not skipped.

To use another disposable database, export `POSTGRES_TEST_DATABASE_URL` for the
DB-API adapter and `DBOS_TEST_DATABASE_URL` for DBOS before `mise run test:postgres`.
Those variables are left unchanged when they are already set. The defaults,
used only when a variable is missing, point at `localhost:5432`. The adapter
accepts `postgresql://...`; DBOS accepts SQLAlchemy URLs such as
`postgresql+psycopg://...`.

Redacted status is local; health contacts the selected engine:

```sh
python -m dagster_workflow_engines status --backend temporal --queue dagster
python -m dagster_workflow_engines health --backend temporal --queue dagster
```

`status` prints binding counts and schema version as JSON. `health` exits
non-zero when the engine cannot be reached or any one binding check fails.
Neither command prints payloads or database URLs.

Stop foreground processes with Ctrl-C. Use `docker compose stop` to stop
PostgreSQL without deleting its volume. Retain `.state/`, instance storage,
and outputs when testing recovery.
