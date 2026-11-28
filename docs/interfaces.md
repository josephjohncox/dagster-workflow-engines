# Package interfaces

## Dagster delegation

Your Dagster job needs an import that Temporal or DBOS already runs. Call that
workflow from the job instead of copying its retry and wait logic into an op.
Dagster keeps control of the surrounding graph.

The `durable_workflows` Dagster resource yields a `Coordinator`. Configure its
backend and storage using the same fields as the run launcher. Given a configured
coordinator, submit an existing workflow that accepts one JSON-compatible dict:

```python
from dagster_workflow_engines.core import Submission

execution = coordinator.submit(
    "orders:batch-001",
    Submission("existing-workflow", {"batch_id": "001"}, queue="orders"),
)
result = coordinator.wait(execution, timeout=3600)
```

`submit` returns the same execution for identical input/key retries.
`status`, `result`, `cancel`, and `reconcile` operate on that binding.

The submission is frozen when `Submission(...)` is constructed. The payload must
be a top-level `dict` of portable JSON: `None`, `bool`, `int`, finite `float`,
`str`, `list`, and `dict` with `str` keys. Tuples, sets, bytes, other objects,
`NaN`/`Infinity`, non-string keys, `str`/`int` subclasses (for example
`StrEnum`) and cycles are rejected with `TypeError` or `ValueError` before anything is reserved or sent;
nothing is silently converted. The submission copies the payload, so changing
the dictionaries you passed in afterwards does not change the request, its
fingerprint or what is sent. `Submission.payload` returns a new ordinary
dictionary on each access, and the engine receives one built from the frozen
bytes both on the first send and on recovery. Nesting has no separate limit; only
Python's JSON encoder limits it, as before. Object keys reach the engine in
sorted order rather than insertion order, which recovery already did.

Earlier releases accepted any `json.dumps`-encodable value, including tuples and
integer keys, and silently re-encoded them. A binding that was already reserved
is not rewritten: recovery replays it from its own stored request body under the
execution ID recorded for it. Submitting a new request under such an old key
compares the new request's digest with the stored one and can still raise
`ConflictError`. The request layout stored and sent on the control wire is
unchanged: the keys `workflow`, `payload` and `queue`.

`Coordinator.result` and `wait` return whatever the engine returns for a
foreign workflow; they are typed `object`, not JSON.

Python API changes for callers that used the internals: `Submission` is a frozen
class, not a dataclass, so `dataclasses.asdict`, `replace` and `fields` do not
apply to it (use `to_wire()` and the constructor). `Bindings.reserve(engine, key,
submission)` takes a `Submission` and returns a `Reservation` (an `Execution` plus
the submission) instead of taking a request dict and returning an `Execution`.
`Bindings.pending` returns `Reservation` objects. `dagster-workflow-engines` now
imports `workflow_ipc.proof_annotations` and `workflow_ipc.receipts`, so it needs
the matching `workflow-ipc`; both packages are still versioned 0.1.0, so a version
and dependency-floor bump belongs to the release decision.
`wait` is a blocking client/op helper: do not call it inside replayed workflow
code. Use the backend's own durable wait primitives there.

A `Coordinator` created by the resource closes its client on resource teardown.
Close manually constructed coordinators with `coordinator.close()`.

## Arrow messages

`workflow_ipc.messages.Envelope` carries a schema version, message ID, kind,
submission key, correlation ID, causation ID, UTC timestamp, content type, and
binary payload. `Envelope.json` supplies canonical JSON payload encoding.

```python
from workflow_ipc.messages import Envelope, decode, encode

message = Envelope.json(
    "workflow.submit.v1",
    "orders:batch-001",
    {"workflow": "existing-workflow", "payload": {"batch_id": "001"}, "queue": "orders"},
)
assert decode(encode(message)) == message
```

The wire encoding is one non-null Arrow record under a fixed versioned schema.
Decoding checks schema metadata, version, row count, and a wire-size limit.
There is no pickle in this message format. Retain the original envelope when
retrying a send; changing its timestamp or payload under the same message ID is
an identity conflict.

### Durable receipt

A receiver may be able to accept a command before a worker is free to process
it. Commit it to an inbox first. Then the sender can stop retrying without
waiting for the work to finish, and the receiver can process it after a restart.

```python
from workflow_ipc.database import Database
from workflow_ipc.flight import MessageClient, MessageServer
from workflow_ipc.mailbox import Mailbox

db = Database("sqlite:///.state/messages.db")
inbox = Mailbox(db, "orders.inbox")
server = MessageServer(inbox=inbox)
client = MessageClient(f"grpc://127.0.0.1:{server.port}")
try:
    receipt = client.send(message)
    assert receipt.durable
    delivery = inbox.claim(lease_seconds=60)
    assert delivery is not None
    # Perform idempotent application work here.
    inbox.ack(delivery)
finally:
    client.close()
    server.shutdown()
```

Use `Database("postgresql://...")` with the `postgres` extra for PostgreSQL.
A claim has a fencing token. Expired/replaced leases cannot acknowledge another
worker's delivery. Use `retry(delivery, delay=...)` to release a failed attempt.

`dispatch_one(outbox, client.send)` leases an outbox item, sends it, and
acknowledges only a durable receiver receipt. A lost receipt causes redelivery.
The receipt must be a `Receipt` for the same message ID whose `durable` is
exactly `True`; a receipt that is direct, for another message, or merely truthy
leaves the item queued for retry. This checks what the receiver reported over
the authenticated channel. It does not prove that the receiver committed the
message to disk. `MessageClient.send` decodes the two-field JSON receipt
strictly and rejects any other shape.

### Direct receipt

For a live progress update that the recipient can afford to miss, a callback is
enough. Use a durable inbox if the update is the only record of work to do.

Pass `handler=callable` instead of `inbox=mailbox` to `MessageServer`.
The handler runs before the direct receipt, whose `durable` flag is false.
No retained inbox or automatic recovery is promised. Exactly one mode must be
selected.

### Flight TLS and authentication

`grpc://127.0.0.1` and `grpc://localhost` stay plaintext when no security
object is supplied. A remote or wildcard bind is rejected unless
`FlightServerSecurity` supplies TLS and either a bearer token or a client CA,
or `allow_insecure=True` is set explicitly. Clients of `grpc+tls://` must pass
the server CA in `FlightClientSecurity.root_certificates`. Hostname
verification stays enabled. Bearer failures and mTLS failures are reported as
authentication errors and do not echo the token.

```python
from workflow_ipc.security import FlightClientSecurity, FlightServerSecurity

server = MessageServer(
    "grpc+tls://127.0.0.1:0",
    inbox=inbox,
    security=FlightServerSecurity(
        certificate=server_cert_pem,
        private_key=server_key_pem,
        bearer_token=token,
    ),
)
client = MessageClient(
    f"grpc+tls://127.0.0.1:{server.port}",
    security=FlightClientSecurity(root_certificates=ca_pem, bearer_token=token),
)
```

Set `client_certificate_authority` on the server and `client_certificate` plus
`client_private_key` on the client for mTLS. The same security objects apply to
`ArtifactServer` and `ArtifactClient`. Every Flight method checks the peer
before it reads or writes; methods this service does not implement fail after
that check.

### Temporal and DBOS transport security

`TemporalEngine` and the worker accept `TemporalSecurity`. Loopback addresses
may remain plaintext for `temporal server start-dev`. Other addresses require
TLS plus an API key or a client certificate unless `allow_insecure` is set.
The API key is passed only to `Client.connect` and is redacted from the engine
identity and connection errors. The development server in Temporal CLI 1.10
does not expose a TLS listener. That is a limit of `start-dev`, not a statement
that OSS Temporal lacks frontend authentication. Tests may put a local TLS
terminator in front of that loopback server and forward HTTP/2. That proves
SDK RPC and a worker over verified TLS or mTLS. The terminator does not
authorize API keys, and `start-dev` does not either. A workflow that succeeds
while presenting an API key is not evidence that self-hosted Temporal checked it.

`python -m dagster_workflow_engines status` prints redacted JSON for local
bindings. It does not open an engine client, migrate, or add columns. A
database that has never been migrated reports `schema_version: null` and an
empty binding list. A baseline `workflow_bindings` table without
`dagster_applied` is still read; those rows are reported as not applied.
`health` is different: it opens the engine and checks each binding on its own,
and it exits non-zero if the engine or any one binding check fails. Neither
command prints database URLs, API keys, or request payloads.

DBOS PostgreSQL TLS uses libpq parameters on `DBOS_DATABASE_URL` or the
`dbos_sslmode`, `dbos_sslrootcert`, `dbos_sslcert`, and `dbos_sslkey` settings.
Those values are merged into the system database URL and are not stored in the
DBOS deployment identity. Queue names, concurrency, and the executor bound are
described in [DBOS queue and executor bounds](dbos-configuration.md). `status
--backend dbos` includes that policy and still omits the database URL.

### Engine control

`dagster_workflow_engines.messages.ControlHandler(coordinator, database)`
implements these JSON payload contracts:

| Kind | Payload | Reply |
| --- | --- | --- |
| `workflow.submit.v1` | `Submission`: workflow, payload, queue | engine, key, execution_id |
| `workflow.status.v1` | `Execution`: engine, key, execution_id | execution_id, status |
| `workflow.cancel.v1` | `Execution` | execution_id, cancel_requested |

The envelope supplies the submission key for submit commands. Replies use
`workflow.reply.v1`, correlate to the original message, and are persisted so
processing the same message returns the same reply. Use a new message ID for a
fresh status observation.

`process_one(inbox, handler, replies)` performs one leased command and commits
its reply to a replies mailbox before acknowledging processing. Send replies
through a durable outbox for a remote consumer. A command failure releases the
lease for retry; this version does not implement a poison-message dead-letter
policy.

## Arrow artifacts

A report needs the table that an earlier job produced. Send its reference rather
than copying rows into workflow history. Keep the checksum so the reader can
reject a changed file, even if the path still exists.

`LocalArtifactStore` writes immutable Arrow files and returns
`ArtifactRef(uri, sha256, format)`. File and directory fsync precede publication.
Reads verify the checksum. The runner also accepts checksum-verified Parquet
references with `format="parquet"`.

`workflow_ipc.transfer.ArtifactServer` and `ArtifactClient` use Flight
`DoPut`/`DoGet` to stream record batches. `client.put(table)` returns a Flight
reference. `client.get(reference, local_store)` downloads it and returns a local
reference for DataFusion input bindings.

The first implementation uses local/shared files, not object storage. Retain
referenced artifacts for at least as long as their workflow/checkpoint history.
Do not assume a file URI from one host is readable on another.

### Migrations

`workflow_ipc.migrations.migrate(database, schema)` is the shared upgrade
interface. `installed_version` reports a namespace, and `SchemaVersionError`
means the database is newer than this process. Packages register:

| Namespace | Owner | Version |
| --- | --- | --- |
| `workflow_ipc.mailbox` | `Mailbox` | 1, baseline message table |
| `workflow_ipc.artifacts` | publication registry | 2, objects, pins, leases, and opaque registry id |
| `dagster_workflow_engines.bindings` | `Bindings` | 2, baseline plus `dagster_applied` |
| `dagster_workflow_engines.control_replies` | `ControlHandler` | 1, baseline reply table |
| `dagster_workflow_engines.triggers` | `DagsterIngress` | 1, baseline trigger table |
| `datafusion_workflows.checkpoints` | `DataFusionRunner` | 2, baseline plus `inputs` and `completed_at` |
| `datafusion_workflows.pipelines` | `DataFusionRunner` | 1, baseline pipeline table |

`dagster_workflow_engines.persistence.migrate_persistence` and
`datafusion_workflows.runner.migrate_persistence` run those namespaces for
recovery tests. Startup of the owning object also migrates. Migration 1 matches
the previous unversioned tables, so existing rows remain readable.

### Retention and artifact GC

`workflow_ipc.retention.apply_retention(database, policy, artifact_root=..., dry_run=True)`
does not change anything until `dry_run=False`. `RetentionPolicy` horizons are
ages in seconds; leave a field `None` to skip that action. Redaction and
checkpoint expiration never delete identity rows. Expired checkpoint results
raise `RetentionExpired` on the same submission instead of rerunning it.
Garbage collection refuses symlink roots, does not follow symlinks, and will not
delete an incomplete checkpoint's artifacts when that checkpoint has no recorded
inputs. It does not read or delete Temporal or DBOS history. A file is deleted
only after its publication in this registry is released and that retirement
commits; `finish_retired_artifacts` records `unlinked_at` before it unlinks, and
repeats the unlink if the process dies in between. One registry owns one
artifact root. The registry id is an opaque UUID in `artifact_authority`, not a
hash of the database URL. The root stores that id in `.artifact-authority`.
A second registry, a second root, or an unmanaged write on a fenced root fails
before a reference is returned. Bytes that already existed without a registry
row keep an opaque `legacy:{digest}` pin until that holder is released.
`DataFusionRunner.run(..., retain_history=True)` — used by the native DBOS and
Temporal stage wrappers — adds an opaque `history:{submission_key}` pin in the
same transaction as the checkpoint result. Checkpoint expiration does not
release it. Foreign references still need an explicit `pin_artifact`. Age is
not evidence that a file is unused. See [artifact authority](artifact-authority.md).

## DataFusion SQL and serialized plans

Use SQL when the query lives with the job. Use Substrait when a separate planner
produces the logical plan. Either way, the runner can reopen a committed result
instead of running the stage again after a client restart.

```python
from datafusion import SessionContext
from datafusion.substrait import Serde
from datafusion_workflows.runner import DataFusionRunner, Query
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database

store = LocalArtifactStore(".state/artifacts")
runner = DataFusionRunner(Database("sqlite:///.state/datafusion.db"), store)
sql = "select cast(42 as bigint) as answer"

sql_output = runner.run("answer:sql", Query.sql(sql))
plan = Serde.serialize_bytes(sql, SessionContext())
plan_output = runner.run("answer:plan", Query.substrait(plan))
assert store.read_table(sql_output).to_pydict() == {"answer": [42]}
assert store.read_table(plan_output).to_pydict() == {"answer": [42]}
```

Query definitions carry an exact DataFusion version. Substrait inputs are base64
encoded for JSON-safe workflow payloads. Register tables in the producer context
before serializing plans that reference those tables, then provide matching
input bindings to the runner.

`run_pipeline(runner, key, stages)` executes a validated stage DAG. Each
`Stage(name, query, inputs)` maps table names to external `ArtifactRef` objects
or to the names of earlier stages. Graph/key conflicts fail before reusing an
older pipeline's checkpoints.

A completed stage checkpoint reuses its committed output. Interrupted queries
restart. This does not resume a DataFusion operator halfway through execution.
Version 2 checkpoint rows record input artifact identities and `completed_at`.
Rows upgraded from the baseline leave those columns null; null `completed_at` is
not eligible for result expiration, and a null-input incomplete checkpoint blocks
artifact deletion.

### Native durable wrappers

Both backends register a workflow named `datafusion.stage.v1`. Its JSON request:

```python
request = {
    "submission_key": "answer:durable",
    "query": Query.sql(sql).to_dict(),
    "inputs": {},  # table name -> ArtifactRef.to_dict()
}
```

Submit that request using a `Submission("datafusion.stage.v1", request)` or compose
the stage wrapper inside native backend workflows. Workers read
`DATAFUSION_DATABASE_URL` and `DATAFUSION_ARTIFACT_ROOT`; database credentials do
not belong in workflow payloads. Native wrappers checkpoint one stage at a time.

## Reverse triggers

An engine workflow can ask Dagster to refresh a dataset, then use its result in
another step. Supply a key for that refresh so retrying a lost submission reply
does not request a second build.

A `dagster.trigger.v1` workflow accepts:

```json
{
  "target": "static",
  "submission_key": "external:batch-001",
  "wait": true,
  "cancel_on_parent": false,
  "config": {},
  "tags": {}
}
```

Targets resolve through the worker's trusted allowlist. Launch-only returns the
Dagster run ID. Durable-wait returns its successful terminal state or raises on
failure/cancellation. Input/key conflicts fail instead of creating another run.
Cancellation propagation is opt-in and uses the worker's reconciler.

See [the recovery contract](design.md) for ownership, storage, retention,
cancellation, and first-version limits.
