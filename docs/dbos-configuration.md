# DBOS queue and executor bounds

The DBOS worker runs two finite queues. Reverse triggers (`dagster.trigger.v1`)
are control-plane work: a `wait: true` execution stays pending until the Dagster
run finishes, and DBOS holds that workflow's queue slot the whole time. Pushdown
(`dagster.pushdown.v1`), step handoff (`dagster.step.v1`), and DataFusion stages
(`datafusion.stage.v1`) are compute work. They must not share a finite slot pool
with those waits. Spare slots on one shared queue are not a fix; two full wait
parents on a concurrency of two leave a pushed child pending forever.

## Defaults

`--queue` is the compute queue. It still defaults to `dagster`, which is the
queue existing pushdown and step submissions already use. The paired control
queue defaults to `{queue}__control`. Each queue's global concurrency defaults
to 16. The worker's `max_executor_threads` defaults to 16.

Waiting does not consume an executor thread. Pushdown continuations and trigger
polls park on the DBOS event loop (`await` on the child handle, or
`DBOS.sleep_async`) and return the thread. The thread cap bounds step bodies
and other synchronous DBOS work. It does not have to grow with history depth.
`MAX_HISTORY_TICKS` still limits how many frontiers one workflow execution
records before it starts a deterministic continuation. Raising that constant is
not how the executor stays bounded.

## Overrides

Set the same values in the worker process and in any client process that should
follow them:

| Variable | Meaning |
| --- | --- |
| `DBOS_CONTROL_QUEUE` | Control queue name. Must differ from the compute queue. |
| `DBOS_CONTROL_CONCURRENCY` | Global concurrency for the control queue. Integer ≥ 1. |
| `DBOS_COMPUTE_CONCURRENCY` | Global concurrency for the compute queue. Integer ≥ 1. |
| `DBOS_MAX_EXECUTOR_THREADS` | Worker thread-pool size. Integer ≥ 1. |

`python -m dagster_workflow_engines status --backend dbos` prints these names
and bounds. It does not print `DBOS_DATABASE_URL`, passwords, certificate
paths, or submission payloads.

## What `Submission.queue` means

A coordinator built from config routes only when the requested queue is the
configured compute queue or the configured control queue:

- `dagster.trigger.v1` is enqueued on the control queue.
- The three compute workflows above are enqueued on the compute queue.
- Any other workflow name stays on the requested queue.

The stored submission keeps the caller's queue string. Routing changes only
the DBOS enqueue. A `DBOSEngine` constructed without this policy, which is how
the direct SDK tests build it, does not rewrite queues.

A requested queue that is neither of those two names is passed through for
every workflow, including triggers and pushdown. Putting waits and compute on
that one finite queue can stall again. That is the caller's queue, not the
built-in default. Unknown workflows are not moved onto the control queue and
are not given a private queue.

## Application versions and worker registration

DBOS derives its application version from every workflow registered in a process
and the application name. A worker that registers a different source set can
therefore cease to be the latest version eligible to dequeue versionless client
submissions. The CLI uses application name `dagster-workflow-engines`: use
consistent package versions and registration flags (especially `--datafusion`)
for workers in that application. Do not assume changing `WORKFLOW_DEPLOYMENT`
alone creates a separate DBOS application.

For different registration profiles, use separate system databases/queues or an
explicitly configured custom DBOS host with a distinct application name. Keep
compatible workers available for in-flight histories during rollout. Tests use
unique application and queue names per scenario so running an isolated file
cannot change which version a subsequent combined test run may dequeue.

## Recovery limits

`ORCHESTRATION_CODE_VERSION` is still
`dagster-workflow-engines.orchestration/1`. A recorded mismatch fails before
further graph commands run. DBOS separately hashes the workflow source into
the application version. This worker does not resume a pushdown or trigger
that is parked inside the older synchronous `get_result` / `DBOS.sleep` body:
those rows belong to the previous source hash. Leave them on a process running
that source, or cancel them. New submissions use the non-blocking waits.

Open-source DBOS has no suspend mode. `recv(suspend=True)` and
`sleep(suspend=True)` are Transact Enterprise features and are not used here.
Cancellation of a waiting trigger is still observed on the next status step,
within about one sleep interval, not by preempting the sleep itself.
