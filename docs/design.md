# Execution design and recovery contract

## Execution seams

Dagster's normal run coordinator retains admission and queue policy.

| Mode | Dagster seam | Graph scheduling |
| --- | --- | --- |
| Existing workflow delegation | `durable_workflows` resource and `Coordinator` | Dagster |
| Whole-job pushdown | `DurableRunLauncher` | Temporal or DBOS workflow |
| Individual-step handoff | `durable_executor` | Dagster's step-delegating executor |

Whole-job pushdown is the primary path. An engine-owned parent records a ready
frontier, schedules each Dagster step as a Temporal activity or DBOS child
workflow, waits for that frontier, then requests the next one. The job is not a
single opaque retried activity.

A short activity/DBOS step reconstructs Dagster's `ActiveExecution` from its plan
and committed event log. Static dependencies, dynamic map/collect, optional
outputs, and explicit retries use Dagster's state machine, not a separate graph
language. Mapping keys come from recorded outputs. Dagster code, database access,
and IO execute outside replayed workflow code.

Scheduling currently advances in frontiers, not as soon as each member finishes.
Temporal periodically continues as new to bound frontier iterations in history.
Large frontiers and dynamic-state snapshots can still reach engine payload or
history limits.

Step handoff retains Dagster's graph scheduler. External work can finish while
its run worker is unavailable, but automatic restart of the remaining Dagster
graph is not promised in that mode.

Custom executors use Dagster internals. The dependency range stays within
Dagster 1.13; uv locks all dependencies.

## Submission and reconciliation

One caller key identifies a logical submission within an engine deployment:

1. Commit its binding and input fingerprint before contacting the engine.
2. Submit with the binding's deterministic execution ID.
3. Record acceptance without replacing that ID.
4. After recovery, retry unconfirmed intents with the same ID; otherwise query
   the existing execution.
5. Persist terminal observations. Do not create replacement executions.

Different input under the same key is an error, including after completion.
Use a new key for an intentional rerun. Keep backend identity, namespace,
deployment name, queue, and storage settings consistent across clients/workers.

The worker CLI reconciles periodically. Its one-shot `reconcile` command also
applies terminal engine state to Dagster. The custom launcher's health check
allows run monitoring to check the external execution rather than a local PID.

This is not exactly-once application execution. Activities can repeat after an
ambiguous failure. Successful Dagster steps have an event-log guard; interrupted
steps can execute again. Side effects and IO managers must tolerate retries.

Keep bindings and backend deduplication history for the required retry horizon.
If both the response and local acceptance record were lost, resolve the intent
before the backend forgets its execution ID. Purging identity history is not a
safe rerun mechanism. Terminal-state caching does not retain arbitrary results
after backend result retention expires. Expiring our own checkpoint cache is an
explicit marker: the same submission key fails instead of running the stage again.

## Reverse triggers

An operator-configured `TARGETS` map allowlists jobs. A caller key produces a
deterministic run ID enforced by Dagster run storage. This avoids racy GraphQL
lookup-before-launch deduplication.

The ingress creates and submits runs through the standard coordinator. Queued
submission does not access a workspace; immediate launchers require one. This
implementation uses shared Dagster storage, not a remote GraphQL ingress.

Native trigger workflows support launch-only and durable-wait operation.
`cancel_on_parent` is opt-in. Temporal attempts workflow cancellation cleanup.
The external reconciler also covers stopped DBOS parents and hard-terminated
Temporal parents. Keep it running. Cancellation is a request, not a guarantee
that synchronous user code stops immediately.

The first submitting wrapper is the recorded parent owner. A launch-only wrapper
ends after submission; use durable-wait or explicit cancellation from a longer
lived caller when the Dagster run must follow that caller's lifetime.

## Arrow delivery

The versioned envelope carries a message ID, caller key, correlation and causation
IDs, kind, content type, timestamp, and payload.

- Durable Flight acknowledges a committed receiver inbox entry.
- Direct Flight invokes a callback without persistent receipt.
- Processing leases and acknowledgements are separate from receipt.
- An outbox accepts only durable receipts before acknowledging delivery.
- Stable IDs, retained completed identities, lease fencing, and cached control
  replies support retry and deduplication.

SQLite provides local file-backed storage; PostgreSQL provides the intended
shared database adapter. Neither makes arbitrary external effects atomic with
message acknowledgement.

Flight also streams Arrow artifacts. Upload receipts follow file and directory
fsync. The artifact adapter uses content-addressed files. Download remote Flight
artifacts to a local/shared store before passing them to the local DataFusion
runner.

## DataFusion execution

SQL and Substrait logical plans use the same stage interface. Definitions carry
an exact DataFusion version. Named bindings reference checksum-verified Arrow or
Parquet inputs. Outputs are immutable Arrow files with committed checkpoints.

Completed checkpoints survive reopening the runner. A query without a committed
checkpoint restarts: this is stage-level durability, not mid-query resume.
Duplicate computations can occur concurrently; one checkpoint wins publication.
The winning file is renamed into the artifact store in the same locked
transaction that stores its checkpoint, so garbage collection cannot treat that
publish as an orphan.

`run_pipeline` validates the stage DAG before execution and binds its graph to
the caller key. Native wrappers expose one stage per workflow, for composition
with the backend's own durable orchestration.

This is not a distributed DataFusion scheduler. There is no shipped UDF/extension
registry, physical-plan portability, mutable-table snapshot mechanism, or remote
object-store credential manager. SQL with side effects or volatile functions
needs an application-specific retry contract.

## Verification and limits

Tested locally with real workers/libraries:

- Static and dynamic pushdown through the custom launcher on Temporal and
  DBOS/SQLite; static and dynamic step handoff on both engines.
- Empty dynamic expansion, optional outputs, and explicit retries in real
  Dagster subprocesses.
- Key conflicts, concurrent duplicate submissions, lost-response simulation,
  client/instance closure, and reattachment. A separate test kills the submitting
  process while each backend is still running, then verifies completion,
  reattachment, and one start/success event per Dagster step.
- Native reverse launch/wait/cancellation policies on both engines. Wait tests
  inject a terminal Dagster event; actual job execution is tested separately.
- SQL/Substrait stages on both engines, local stage DAGs, checkpoint reopening,
  empty outputs, and checksum rejection.
- Both Flight message modes, Flight artifact transfer, mailbox contention,
  lease fencing, and lost-receipt redelivery.
- Flight bearer authentication and mTLS over real RPC, including rejected
  tokens, untrusted certificates, and wrong host names. Loopback plaintext
  remains the default.
- Temporal SDK clients and workers complete a workflow over verified mTLS
  by using a test-only TLS terminator in front of `temporal server start-dev`.
  Unknown CAs, wrong SANs, missing client certificates, and client certificates
  from another CA fail before that workflow. The terminator and `start-dev` do
  not check API keys; a successful call that presents one is not authorization.
  The development server itself still has no TLS listener.
- `status` prints redacted local binding JSON without opening an engine client.
  `health` checks each binding independently. A terminal Dagster run is opened
  once when its engine result is applied, then left closed on later passes.
- DBOS PostgreSQL connections preserve libpq SSL parameters. A live server
  with `sslmode=verify-full` is checked, including unknown-CA and wrong-host
  rejection.

- Payload and frontier bounds are enforced: at most 32 ready steps are
  scheduled per tick, a step payload above 1 MiB fails before execution, and
  both engines continue a pushdown after two frontier iterations under
  orchestration code version `dagster-workflow-engines.orchestration/1`.
  A different recorded version fails instead of replaying incompatible history.
  Declared Dagster concurrency pools claim global slots when the event log
  supports them and are rejected before work starts otherwise. Repository load
  data and non-reconstructable code origins fail clearly.
- Process-kill tests cover engine acceptance before the local submitted bit,
  event-log completion before activity acknowledgement, dynamic map/collect
  after a worker process restart, inbox commit before receipt, outbox receipt
  before processing acknowledgement, lease fencing, artifact fsync/rename, and
  DataFusion checkpoint commit. Barriers, not sleeps, establish the cut.

Still required before claiming production durability:

- Certificate rotation and a production Temporal frontend. TLS material is
  operator-supplied. `temporal server start-dev` has no TLS listener; tests may
  terminate TLS in front of that loopback server without making it a production
  authorization boundary.
- Operational monitoring beyond the repository's own redacted status output.
- DBOS histories that already recorded more than two frontier iterations under
  an older unbounded loop are not replayed by this code version; drain them.
  Temporal activities started before the heartbeat command sequence are not
  given the new heartbeat timeout.

## Schema migrations and retention

`workflow_ipc.migrations` applies namespaced versions in one transaction for
SQLite and PostgreSQL. Version 1 is the historical `CREATE TABLE` baseline, so an
old database gains a version row without rewriting bindings, messages, or
checkpoints. A database newer than the running code is rejected before DDL.
Concurrent migrators serialize on a PostgreSQL advisory lock or SQLite's writer
lock. A failed statement rolls the version and DDL back.

Recovery tests should call `migrate` / `migrate_all`, `Mailbox` startup,
`dagster_workflow_engines.persistence.migrate_persistence`, or
`datafusion_workflows.runner.migrate_persistence` instead of creating tables.

`workflow_ipc.retention.apply_retention` is dry-run unless `dry_run=False`.
Horizons are seconds, and `None` disables that action:

- Acknowledged, unleased mailbox bodies may be cleared after
  `redact_done_message_bodies_after`. The message id and digest stay, so a
  duplicate delivery is still a duplicate and is not claimed again.
- Checkpoint rows with `completed_at` may have their result replaced after
  `expire_checkpoint_results_after`. The row and input digest stay. A later
  `run` with the same submission raises `RetentionExpired` instead of recomputing.
- Only artifacts explicitly published into `workflow_ipc.artifacts` and then
  released can be retired. `orphan_artifact_min_age` delays that deletion. It
  does not prove that a file is unreferenced. Files this registry never adopted
  stay in place, including a legacy file that was already in the directory when
  the registry was introduced. Adopting those bytes adds an opaque
  `legacy:{digest}` pin. References in another database, or in Temporal/DBOS
  history this process did not itself return, are visible only when the caller
  records an opaque pin and later releases it. A native stage wrapper pins
  `history:{submission_key}` before it returns the result.
- Publication, retirement, and collection take the artifact-root flock before
  the database publication lock. The root's fence names one opaque registry
  UUID. Dry-run does not write that fence and does not claim a foreign root.
- A pending `.pending-*` file is deleted only after its publication lease is
  released or expires and `pending_artifact_min_age` has elapsed. An active
  lease is not deleted, and an unleased temp file is not treated as abandoned.
- Retirement rows commit before any unlink. `unlinked_at` commits before the
  bytes are removed. If that commit fails, the file and the previous reference
  remain. `finish_retired_artifacts` completes a committed retirement after a
  crash. Republishing the same digest clears the retirement. A pin is refused
  when the bytes are already gone, even if `unlinked_at` has not been set.

An incomplete checkpoint whose inputs were not recorded blocks artifact deletion.
Symlinks, non-files, and names that are not direct children of the artifact root
are never deleted. The collector does not open Temporal or DBOS history tables.

Repository-load-data jobs are explicitly rejected. Cross-host workers require
shared instance storage, code, and IO-manager outputs. Worker entry points are
trusted execution environments, not public arbitrary-code endpoints.

## References

- [Dagster run coordinators](https://dagster.io/docs/deployment/execution/run-coordinators)
- [Dagster launchers](https://dagster.io/docs/deployment/execution/run-launchers)
- [Dagster executors](https://dagster.io/docs/guides/operate/run-executors)
- [Dagster monitoring](https://dagster.io/docs/deployment/execution/run-monitoring)
- [Temporal activities](https://docs.temporal.io/activity-definition)
- [DBOS workflows](https://docs.dbos.dev/python/tutorials/workflow-tutorial)
- [Arrow Flight](https://arrow.apache.org/docs/format/Flight.html)
- [Arrow IPC](https://arrow.apache.org/docs/python/ipc.html)
- [DataFusion Substrait](https://datafusion.apache.org/python/autoapi/datafusion/substrait/index.html)
