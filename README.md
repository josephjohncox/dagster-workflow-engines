# Dagster workflow engines

Run Dagster jobs on Temporal or DBOS workers and keep the run history in
Dagster. A workflow can also submit a Dagster job and wait for its result.
Use the Arrow mailbox and DataFusion stage packages on their own if you do not
need Dagster.

**Status: experimental, tested for local/self-hosted use.** Real-worker and
process-kill tests cover both engines, SQLite/PostgreSQL, secure Flight and
recovery. See the [acceptance evidence](docs/hardening-evidence.md) for measured
coverage and deployment limits.

## Run an example

| If this happens in your system | See what the example does |
| --- | --- |
| A deploy stops the process scheduling your overnight evaluation | [AI evaluation batch](docs/use-cases.md#ai-evaluation-batch): schedule the remaining steps from an independent worker and keep the Dagster run history |
| An agent times out after asking for a warehouse refresh | [Agent tool call](docs/use-cases.md#agent-tool-call): retry the request without starting a second rebuild |
| Report generation fails after an expensive scan and normalization | [Local data pipeline](docs/use-cases.md#sql-and-substrait-pipeline): use the saved stage output instead of scanning again |
| Release review runs later than scoring and needs the exact results | [Release check](docs/advanced-examples.md): find the original run and pass its score artifact to the report stage |
| A receiver writes a notification but the sender misses the reply | [Lost Flight receipt](docs/advanced-examples.md#lose-a-receipt-and-recover): retry the same message without adding a second inbox entry |

To try the pipeline without starting services, install [mise](https://mise.jdx.dev/)
and run these commands from the repository root:

```sh
mise trust
mise install
mise run setup
mise run example:pipeline -- --key evaluation-report-v1
```

The sample queries are cheap. The point of the second call is to see what a
retry reuses: the saved output, not another execution of the query. To try
retrying a job submission instead, follow the [agent tool walkthrough](docs/walkthrough.md).

## Why combine Dagster with a workflow engine?

Dagster already records run state and retries steps. Keep it on its own if
that covers your pipeline. Add a workflow engine when it already owns part of
the work, or when its workers need to keep a job moving without a Dagster run
worker. For example, Dagster can track partitions while an existing Temporal
workflow waits for a long import to finish.

Consider a crash after the engine accepts a request but before Dagster records
the reply. Starting a new workflow on restart can duplicate work. The adapter
writes the request before it calls the engine and retries with the original
execution ID. It rejects a changed request under the same caller key.

For whole-job pushdown, engine workers can continue when Dagster's daemon and
run worker are down. They still need Dagster's persistent storage, job code and
IO outputs. This separates the control-process lifetime from the execution
lifetime; it does not make a missing database or filesystem available.

## Choose where scheduling lives

| Mode | Use it when | Who schedules the graph? |
| --- | --- | --- |
| Existing workflow delegation | A Temporal or DBOS workflow already owns part of the work | Dagster schedules the surrounding job |
| Whole-job pushdown | The job must keep advancing without a Dagster run worker | The engine schedules frontiers of Dagster steps |
| Individual-step handoff | You want engine-backed steps while keeping Dagster's scheduler | Dagster schedules the job; the engine executes steps |

**Whole-job pushdown is the primary path.** The engine runs the job as Dagster
steps, not as one large retried activity. A frontier is a group of ready steps.
Each scheduling pass reconstructs Dagster's execution state from its plan and
recorded events. Static graphs, dynamic mapping and collect therefore use
Dagster's rules rather than a second graph language. Scheduling advances in
frontiers; it is not a general fair or as-soon-as-ready scheduler.

The direction can also reverse: a workflow can submit an allowlisted Dagster
job with a caller-supplied idempotency key, then return immediately or wait for
the run. See the [execution contract](docs/design.md) for recovery, cancellation
and the narrower restart guarantee of step handoff.

## Why Arrow and DataFusion?

Keep tables out of workflow history. Pass an artifact URI and checksum, then read
the Arrow data from the store. With durable Flight, the receipt says the inbox
committed a message. It does not say the consumer processed it. Direct Flight
calls the handler without keeping an inbox for redelivery.

DataFusion queries those artifacts in a worker. Pass SQL or a serialized
Substrait plan through the same stage interface. Use the DataFusion version and
table bindings expected by the plan.

Each successful stage commits its output reference and checkpoint. Recovery
reuses a completed stage; an interrupted query without a checkpoint starts
over. This is useful for durable sequences of local queries, not distributed
DataFusion scheduling or mid-query resume.

## Why three packages?

The orchestration, transport and compute layers have different dependencies.
Keeping them separate lets a workflow use Arrow messaging or DataFusion without
installing Dagster, and lets a Dagster deployment install only its chosen SDK.

| Distribution | Import | Responsibility |
| --- | --- | --- |
| `dagster-workflow-engines` | `dagster_workflow_engines` | Launcher, executor, delegation, reverse triggers, reconciliation |
| `workflow-ipc` | `workflow_ipc` | Arrow envelopes, mailboxes, direct Flight, artifact transfer |
| `datafusion-workflows` | `datafusion_workflows` | SQL/Substrait stages, committed outputs, backend wrappers |

Both execution packages expose separate `temporal` and `dbos` SDK extras.
`workflow-ipc[postgres]` adds the PostgreSQL driver. They share message and
artifact contracts; they do not require a common workflow engine.

## When not to use this

Use Dagster alone if its existing execution and retry model is sufficient. Use
a workflow engine alone if you do not need Dagster's data orchestration. Do not
adopt this integration to get exactly-once external effects: interrupted steps
can run again, so application side effects still need idempotency.

The current design also assumes compatible worker code, persistent shared
storage and reliable filesystem locking. It does not supply a production
Temporal frontend, certificate rotation or an alerting platform. Those
[operational limits](docs/hardening-evidence.md#deployment-and-upgrade-limits)
are part of the contract.

## Development

Prerequisite: [mise](https://mise.jdx.dev/).

```sh
mise trust
mise install
mise run setup
mise run check
mise run test:local
mise run build
mise run check:dist
```

Mise pins Python, uv, and the Temporal CLI. uv locks the dependency graph.
Ruff checks formatting and lint; ty checks types; pytest exercises the packages.
Python 3.13 is the current supported Python version.

`test:local` starts and stops real Temporal development servers and uses DBOS's
SQLite system database. It unsets inherited PostgreSQL test URLs and excludes
the PostgreSQL marker; it does not require Docker. PostgreSQL has a separate CI
job. Verify-full checks need a caller-provided TLS database and do not run in CI.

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

- [Runnable AI, agent, and data pipeline use cases](docs/use-cases.md)
- [Local service setup and troubleshooting](docs/local-development.md)
- [Arrow messaging and DataFusion interfaces](docs/interfaces.md)
- [Execution design and recovery contract](docs/design.md)
- [Protocol invariants and trust catalogue](docs/protocol-invariants.md)
- [Type and proof verification](docs/verification.md)
- [CI coverage and distribution checks](docs/ci.md)
- [Domain vocabulary](CONTEXT.md)

## License

Copyright 2026 Joseph Cox.

Licensed under the [Apache License, Version 2.0](LICENSE).
