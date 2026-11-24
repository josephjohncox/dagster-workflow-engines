# dagster-workflow-engines

Experimental bidirectional Dagster adapters for Temporal and DBOS.

- `adapters.DurableRunLauncher`: engine-owned whole-job pushdown.
- `adapters.durable_executor`: individual-step handoff.
- `adapters.durable_workflows`: delegation to existing named workflows.
- `core.Coordinator`: persisted identities, submit/wait/cancel, reconciliation.
- `triggers.DagsterIngress`: allowlisted, idempotent reverse submission.
- `messages.ControlHandler`: shared Arrow control messages.

Static and dynamic map/collect graphs are exercised on both backends. Backend
SDKs are separate `temporal` and `dbos` extras. Workers need shared Dagster
storage, code, and persistent IO-manager outputs.

Run a worker with `python -m dagster_workflow_engines worker --backend temporal`
or `--backend dbos`. See the repository's `docs/local-development.md` and
`docs/design.md` for examples, recovery semantics, and unverified production
cases. Loopback Temporal and Flight defaults stay compatible with local
development. Remote Temporal clients can use SDK mTLS or an API key, and DBOS
keeps PostgreSQL `sslmode` settings. This version is not production-hardened.
