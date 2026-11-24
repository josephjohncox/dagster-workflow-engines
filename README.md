# Dagster workflow engines

Run durable work from Dagster, or trigger Dagster from Temporal and DBOS.
Choose whole-job pushdown, individual-step handoff, or delegation to an existing
workflow. Separate packages supply Arrow workflow messages and DataFusion stages.

**Status: experimental local/self-hosted implementation.** Real Temporal,
DBOS/SQLite and verified-TLS PostgreSQL tests cover static/dynamic execution,
reverse triggers, SQL/Substrait stages, process-kill recovery, secure Flight,
versioned upgrades and conservative artifact collection. See the current
[acceptance evidence](docs/hardening-evidence.md) for exact results and remaining
validation; this is not universal production certification.

## Packages

| Distribution | Import | Responsibility |
| --- | --- | --- |
| `dagster-workflow-engines` | `dagster_workflow_engines` | Launcher, executor, delegation, reverse triggers, reconciliation |
| `workflow-ipc` | `workflow_ipc` | Arrow envelopes, mailboxes, direct Flight, artifact transfer |
| `datafusion-workflows` | `datafusion_workflows` | SQL/Substrait stages, committed outputs, backend wrappers |

Both execution packages expose separate `temporal` and `dbos` SDK extras.
`workflow-ipc[postgres]` adds the PostgreSQL driver. Messaging and DataFusion do
not depend on Dagster.

## Development

Prerequisite: [mise](https://mise.jdx.dev/).

```sh
mise trust
mise install
mise run setup
mise run check
mise run test:local
mise run build
```

Mise pins Python, uv, and the Temporal CLI. uv locks the dependency graph.
Ruff checks formatting and lint; ty checks types; pytest exercises the packages.
Python 3.13 is the current supported Python version.

`test:local` starts and stops real Temporal development servers and uses DBOS's
SQLite system database. It unsets inherited PostgreSQL test URLs and excludes
the PostgreSQL marker; it does not require Docker. PostgreSQL and verify-full
checks use separate, explicitly configured lanes.

For PostgreSQL-backed checks, start Docker first:

```sh
mise run dev:postgres
mise run test:postgres
```

The Compose database uses local development credentials and a persistent volume.
These tasks do not delete that volume.

Backend extras can be selected independently:

```sh
mise exec -- uv sync --all-packages --extra temporal --locked
mise exec -- uv sync --all-packages --extra dbos --locked
```

The development `setup` task installs both extras.

## Guides

- [Local services and runnable examples](docs/local-development.md)
- [Arrow messaging and DataFusion interfaces](docs/interfaces.md)
- [Execution design and remaining validation](docs/design.md)
- [Domain vocabulary](CONTEXT.md)

Worker processes and Dagster must share persistent instance storage, code, and
an IO manager whose outputs survive process exit. Stopping Dagster's daemon is
different from losing the database or filesystem those workers need.

## License

Copyright 2026 Joseph Cox.

Licensed under the [Apache License, Version 2.0](LICENSE).
