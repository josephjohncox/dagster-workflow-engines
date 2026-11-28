# Start local Dagster and workflow services

Use this guide for the [AI evaluation batch and agent tool](use-cases.md).
The [local SQL and Substrait pipeline](use-cases.md#sql-and-substrait-pipeline)
does not need these services.

Use the repository root as the working directory. Run `mise trust`,
`mise install`, and `mise run setup`. Choose one backend. Use the same variables
in every terminal that runs its services or clients.

## 1. Configure storage

```sh
demo_root="$PWD/.state/demo-temporal"  # Use .state/demo-dbos for DBOS.
export DAGSTER_HOME="$demo_root/dagster"
export WORKFLOW_DATABASE_URL="sqlite:///$demo_root/bindings.db"
export TEMPORAL_ADDRESS="127.0.0.1:7233"
export TEMPORAL_NAMESPACE="default"
export WORKFLOW_DEPLOYMENT="local"
export DBOS_DATABASE_URL="sqlite:///$demo_root/dbos.db"
export DATAFUSION_DATABASE_URL="sqlite:///$demo_root/datafusion.db"
export DATAFUSION_ARTIFACT_ROOT="$demo_root/artifacts"
mkdir -p "$DAGSTER_HOME"
```

`.env.example` lists these variables, but tools do not automatically source it.
Use absolute paths for storage shared between processes. For the Temporal demo,
use a shell without settings for a remote TLS or API-key connection.

## 2. Start the backend

For Temporal:

```sh
cp examples/dagster-temporal.yaml "$DAGSTER_HOME/dagster.yaml"
mise run dev:temporal
```

Leave that terminal running. The Temporal development database lives under
`.state/`, not just in memory.

For DBOS, the local SQLite system database needs no server. Copy the launcher
configuration:

```sh
cp examples/dagster-dbos.yaml "$DAGSTER_HOME/dagster.yaml"
```

For a DBOS demo with PostgreSQL instead, start Docker. Set this URL in every
terminal, then start the local database:

```sh
export DBOS_DATABASE_URL="postgresql+psycopg://workflow:workflow@localhost:5432/workflows"
mise run dev:postgres
```

The Compose service binds to localhost and uses development credentials.
Use a separate `DAGSTER_HOME` and bindings database when changing engines or
system databases. Keep `WORKFLOW_DEPLOYMENT=local` for these examples.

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
parents cannot occupy every compute slot. Before submitting to a fresh DBOS
worker, wait for `DBOS launched!` and `Queue: dagster__control` in its logs.
See [DBOS queue and executor bounds](dbos-configuration.md).

## 4. Start Dagster

In another terminal with the same environment:

```sh
mise exec -- uv run --all-packages --all-extras --locked \
  dagster dev --host 127.0.0.1 --port 3000 -w examples/workspace.yaml
```

Open <http://127.0.0.1:3000>. The workspace includes `evaluation_job` and the
small static, dynamic, empty-dynamic, and retry jobs. UI launches use the
configured durable launcher. Keep this process running for reverse triggers.

## 5. Submit work

Run these small jobs when you need to find which service is holding up a real
job. For the application flows, see the [evaluation and agent examples](use-cases.md).

Replace `temporal` with `dbos` for DBOS.

**Compute check.** If a new worker can run a fixed graph but your evaluation
hangs at collect, try dynamic pushdown. This job checks that the worker picks
up the mapped steps and schedules collect.

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit pushdown --backend temporal --key demo-dynamic-1 --dynamic --wait
```

**Queue check.** If clients need to know when a refresh finishes, check the
return path too. This submits through the Dagster queue and waits for the
terminal run status.

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit trigger --backend temporal --key demo-trigger-1 --wait --cancel-on-parent
```

Dagster's daemon must run to drain the normal run queue. Without `--wait`,
this CLI prints the engine execution identity and exits. To get the Dagster run
ID without waiting for the job, use [`examples.agent_tool --launch-only`](use-cases.md#agent-tool-call).

**Report check.** If job execution works but a report has stalled, check that
the worker registered the DataFusion workflow and can write its output.

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit datafusion --backend temporal --key demo-sql-1 --wait
```

If a separate query planner supplies a serialized plan, run the Substrait
version too. SQL success alone does not check that path.

```sh
mise exec -- uv run --all-packages --all-extras --locked python -m examples.submit datafusion --backend temporal --key demo-plan-1 --substrait --wait
```

The result reference points to a committed Arrow file with `answer = 42`.
Repeat identical input with the same key to reattach. Use a new key for new work.
For Substrait, save the exact plan bytes in real callers. Do not use repeated
serialization as a guarantee of identical request fingerprints. The
[local pipeline example](use-cases.md#sql-and-substrait-pipeline) shows how.

## If a job does not advance

| Symptom | Check first |
| --- | --- |
| The Dagster run stays `QUEUED` | Leave `dagster dev` running. Its daemon drains `QueuedRunCoordinator`. Check the workspace loads the target job. |
| The engine execution stays pending | Check that the worker is running with the same backend, namespace or DBOS deployment, and queue. |
| The worker cannot load a Dagster job or its inputs | Compare `DAGSTER_HOME`, code, and output paths across terminals. Use the same persistent storage. |
| The client times out | Keep the key and input. Check the original run or execution before deciding whether to start new work. A client timeout does not cancel it. |
| Retrying returns a conflict | Check the payload, target, wait policy, or plan bytes. If the request changed, use a new key. Do not delete old state to clear the conflict. |

Use `status`, `health`, and `reconcile` below to distinguish a local binding
from work that reached the engine.

## Individual-step handoff

Suppose one step submits a long inference job, but the rest of the graph
already runs fine in Dagster. Hand off that step without handing over graph
scheduling. Use a normal Dagster launcher with a job configured with
`durable_executor`, as in `examples/step_jobs.py`. Supply execution config:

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

If the external workflow finished while Dagster was offline, reconcile the
original binding so the recorded run shows the result. Do not launch it again.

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

The default Compose database has no TLS listener. `mise run test:postgres`
excludes the `verify_full` marker. For that case, supply a TLS database and a
`DBOS_TEST_DATABASE_URL` with `sslmode=verify-full` and the trusted root CA.
Run `mise exec -- uv run --all-packages --all-extras --locked pytest tests/test_dbos_ssl.py -m verify_full`.

To use another disposable database, export `POSTGRES_TEST_DATABASE_URL` for the
DB-API adapter and `DBOS_TEST_DATABASE_URL` for DBOS before `mise run test:postgres`.
Those variables are left unchanged when they are already set. The defaults,
used only when a variable is missing, point at `localhost:5432`. The adapter
accepts `postgresql://...`; DBOS accepts SQLAlchemy URLs such as
`postgresql+psycopg://...`.

Redacted status is local; health contacts the selected engine:

```sh
mise exec -- uv run --all-packages --all-extras --locked \
  python -m dagster_workflow_engines status --backend temporal --queue dagster
mise exec -- uv run --all-packages --all-extras --locked \
  python -m dagster_workflow_engines health --backend temporal --queue dagster
```

`status` prints binding counts and schema version as JSON. `health` exits
non-zero when the engine cannot be reached or any one binding check fails.
Neither command prints payloads or database URLs.

Stop foreground processes with Ctrl-C. Use `docker compose stop` to stop
PostgreSQL without deleting its volume. Retain `.state/`, instance storage,
and outputs when testing recovery.
