# Dagster workflow engines

Run an AI evaluation batch, launch an approved data job from an agent, or resume
a pipeline from its last committed stage. Use Dagster for the job and event log.
Use Temporal or DBOS when an independent worker needs to own execution.
Arrow messaging and DataFusion stages also work without Dagster.

**Status: experimental, tested for local/self-hosted use.** Real-worker and
process-kill tests cover both engines, SQLite/PostgreSQL, secure Flight and
recovery. See the [acceptance evidence](docs/hardening-evidence.md) for measured
coverage and deployment limits.

## Try a use case

| If you need to… | Run this example |
| --- | --- |
| Score generated answers and inspect each mapped step in Dagster | [AI evaluation batch](docs/use-cases.md#ai-evaluation-batch) |
| Give an agent an approved job, a stable call ID, and a result to wait for | [Agent tool call](docs/use-cases.md#agent-tool-call) |
| Run SQL and Substrait stages, then reuse their committed results | [Local data pipeline](docs/use-cases.md#sql-and-substrait-pipeline) |

**Start with the local pipeline.** From the repository root, with
[mise](https://mise.jdx.dev/) installed:

```sh
mise trust
mise install
mise run setup
mise run example:pipeline -- --key evaluation-report-v1
```

It prints a report for three synthetic answers: two passed and one failed.
Run the command again to reuse the committed queries. This example does not
need Docker, a background service, or a model API key. For your first
engine-backed run, follow the [agent tool walkthrough](docs/walkthrough.md).

For a more demanding example, [hold a release on a hidden regression or recover
from a lost Flight receipt](docs/advanced-examples.md).

## Why combine Dagster with a workflow engine?

Dagster already persists run state and supports retries. If that covers your
pipeline, keep the simpler system. A second orchestrator adds workers, history,
storage and another failure boundary to operate.

The integration becomes useful when you need both Dagster's data model and an
engine-owned workflow. You might track partitions and materializations in
Dagster while an existing Temporal or DBOS workflow coordinates a long-running
import, waits on an external service, or triggers the next data job. Rewriting
that workflow in Dagster duplicates its control flow; treating the whole thing
as one opaque task hides its progress.

The difficult part is recovery across the boundary. Suppose a Dagster process
submits work, the engine accepts it, and the process dies before recording the
reply. Submitting a fresh workflow after restart can duplicate the work. This
project persists a submission intent before making the call and reuses a stable
execution identity when it retries or reconciles. A different input under the
same caller key is an error, not a second execution.

For whole-job pushdown, engine workers can continue when Dagster's daemon and
run worker are down. They still need Dagster's persistent storage, job code and
IO outputs. This separates the control-process lifetime from the execution
lifetime; it does not make a missing database or filesystem available.

## Choose where scheduling lives

You do not have to move every workflow or every job at once.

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

Workflow history is a poor place for large tables. Arrow IPC and Flight give the
workers a shared tabular format and transport; immutable artifact references
let workflow messages name data instead of embedding an entire table. Durable
Flight acknowledges a committed inbox entry. Direct Flight skips that storage
when the application does not need delivery recovery. These are different
contracts, not interchangeable performance settings.

DataFusion provides an in-process SQL engine for those artifacts. SQL supports
handwritten queries; serialized Substrait logical plans let a query-producing
client pass a plan through the same stage interface. Plan execution requires
the configured DataFusion version and supported bindings, not arbitrary
cross-version plan portability.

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
