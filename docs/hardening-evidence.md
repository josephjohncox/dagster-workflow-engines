# Hardening evidence

## Acceptance state

The reviewed candidate is applied to the actual project checkout. Runtime
acceptance and the actual-checkout audit pass. This document separates final
checks from superseded failed runs; it does not claim universal production
readiness.

The baseline `bfa000201e68d1f8b7daa97f140098a0bf140983` identifies the local
snapshot used by isolated hardening repositories, not a commit made in the user
checkout. No user files were overwritten: all 72 original source files matched
that baseline immediately before strict patch application.

Versions exercised: CPython 3.13.18; uv 0.13.9; Dagster 1.13.31; temporalio
1.36.1; Temporal CLI 1.10.1 (server 1.32.2); DBOS 3.6.0; PyArrow 26.0.1;
DataFusion 55.0.0; psycopg 3.3.9; PostgreSQL 18.7; OpenSSL 4.1.0;
pytest 9.2.0; Ruff 0.17.6; ty 0.0.107.

## Current parent verification

- Ruff, formatting, ty, and `uv lock --check` pass.
- Focused handoff validation/deadline tests: 11 passed.
- Native Temporal static/dynamic handoff, args-only sandbox execution, frozen
  baseline history replay, and PostgreSQL DBOS pushdown: 6 passed.
- Instance-scoped and bounded pool-cache tests plus pool metadata/handoff tests:
  16 passed.
- Queue-capacity test repeated three times against SQLite and verify-full
  PostgreSQL: each repetition passed. Waiters remain explicitly held until
  cancellation is observed, then the surviving waiter is released.
- `mise run test:postgres`: 37 passed, 1 skipped, 138 deselected. An isolated
  `tests/test_dbos_integration.py` run then passed both cases; the same mise
  task repeated against the same database again passed 37, with the same one
  expected SQLite-restart skip. Times: 166.96s, 39.99s, 166.38s.
- First **entire** combined collection against verified-TLS PostgreSQL and local
  Temporal: **175 passed, 1 skipped** in 522.64s.
- Isolated DBOS source-set run between collections: **2 passed** in 34.65s.
- Second **entire** combined collection against the **same database**, without
  history deletion/reset: **175 passed, 1 skipped** in 515.92s.
- `mise run test:local -- -q --tb=short -ra`: **146 passed, 30 deselected** in
  502.81s. This includes the SQLite restart alternative skipped above.
- The single skip in each PostgreSQL collection is
  `test_dbos_sqlite_worker_restart`: it is intentionally a separate SQLite lane,
  not an unverified PostgreSQL requirement.
- Fresh independent static review returned **PASS**, with no supported-scope
  correctness blocker. The reviewer explicitly ran no tests; execution evidence
  is the saved command output, not the review verdict.
- Parent verified tracked and untracked source fingerprints match the snapshot
  recorded before the read-only validator ran. Ruff/format/ty and lockfile
  checks pass; all three source distributions and wheels build.

The validation subagent lost DNS access to its model gateway after the local
matrix completed. Its result logs survived. Parent recovered those logs and
verified their source fingerprints before final packaging; the provider error
was not a failed application test. Saved compact logs are under
[`validation/`](validation/).

The PostgreSQL connection uses caller-supplied `sslmode=verify-full` URLs.
`SELECT ssl, version, cipher FROM pg_stat_ssl WHERE pid=pg_backend_pid()`
confirmed TLS 1.3 with `TLS_AES_256_GCM_SHA384`. Credentials, connection URLs,
and private certificate files are not included here.

## Actual-checkout audit

After strict `git apply --check`, the candidate was applied to the project.
From that checkout:

- `mise exec -- uv sync --all-packages --all-extras --locked`: passed.
- `mise run check`: Ruff, format, ty passed; **122 passed, 54 deselected** in
  119.13s for the unit selection.
- Entire verify-full PostgreSQL/Temporal/DBOS matrix: **175 passed, 1 skipped**
  in 833.59s. The single expected SQLite restart case was exercised by the
  separate 146-pass local matrix above.
- `mise run build` and `uv lock --check`: passed; three wheels and three source
  distributions built.
- Active LSP checks on database/runtime/workflow and mailbox/transfer files
  report no errors. The generic SQL-injection heuristic on a fixed
  `FOR UPDATE SKIP LOCKED` suffix was reviewed as a false positive: all values
  use bound parameters.
- A callback parameter was renamed `_descriptor` after the full run (no
  behavior change); real Flight transfer/security tests then passed **8** cases,
  followed by Ruff and ty.

See [`validation/`](validation/) for saved raw matrix logs and the actual
checkout summary. Deployment limits below remain part of the interface.

## Requirement-to-test map

### 1. Real PostgreSQL and DBOS

`test_postgres_integration.py`, PostgreSQL parameters of
`test_schema_migrations.py`, `test_retention.py`, `test_artifact_authority.py`,
plus DBOS pushdown/capacity/queue/restart/native-contract tests exercise real
PostgreSQL. `test_dbos_ssl.py` verifies full certificate/hostname validation,
unknown-CA rejection and authentication failure.

Every independently hosted DBOS integration scenario has a unique application
name and queue. DBOS hashes the workflows registered in a process into its
application version; reusing one fixed application name across isolated and
combined collection was a test-isolation defect, not a valid failed product
claim or a reason to delete engine history.

`mise run test:postgres` honors caller URLs and unconditionally excludes the
`verify_full` marker so its plain-compose default is valid. The two entire
collections above ran against a verify-full server and included those TLS tests. `mise run test:local` deliberately unsets inherited test
PostgreSQL URLs and excludes the PostgreSQL marker, exercising Temporal and
DBOS/SQLite without silently substituting one database lane for another.

### 2. Commit seams and process restart

`test_crash_matrix.py` uses process-local fault hooks and readiness barriers to
kill at artifact fsync/rename, checkpoint UPDATE-before-commit and after commit,
inbox receipt, lease claim, and outbox acknowledgement seams. SQLite and
PostgreSQL run the same assertions: partial output is not published; committed
checkpoints are reused; stale leases cannot acknowledge replacement work;
lost receipts cause deduplicated redelivery.

`test_worker_restart.py` covers accept-before-local-ack recovery with the same
execution ID, dynamic emit completion, partial IO effects, continue-as-new or
DBOS continuations, and incompatible worker versions. Interrupted application
effects can repeat: this is at-least-once, not exactly-once.

`test_daemon_e2e.py` launches the actual Dagster queue/daemon/code server and an
independent workflow worker. It kills Dagster after dynamic steps reach user
code, then requires collect and reverse wait to complete. It injects no
terminal Dagster event.

`test_worker_pid.py` and `test_step_fence.py` kill individual caller/helper PIDs.
The actual compute process retains the step flock; parent-pipe EOF prevents a
new launch, unique attempt args avoid unlink races, and retries cannot overlap
a surviving fenced computation.

### 3. TLS, authentication and redaction

`test_flight_security.py` uses actual Flight RPC for bearer authentication,
missing/wrong tokens, CA/SAN failures, mTLS client-certificate failures and
successful authorized message/artifact transfer. Remote insecure listeners
require an explicit operator bypass.

`test_temporal_mtls.py` completes a real worker/workflow RPC through a test-only
mTLS terminator in front of loopback `start-dev`, with certificate rejection
controls. `test_temporal_security.py` verifies option propagation and secret
redaction. The dev server and terminator do not authorize API keys; presenting
a key is not proof of authorization. Production frontend policy belongs to the
operator.

`test_observability.py` verifies JSON status/health redaction. Status does not
connect to an engine or perform DDL, including on baseline bindings tables.

### 4. Versioned transactional upgrades

`workflow_ipc.migrations` uses a shared bootstrap lock before per-namespace
migration locks. SQLite and PostgreSQL tests cover concurrent namespaces,
rollback, future-version refusal and preservation of baseline rows.

Artifact authority has a persistent random registry UUID, independent of URL
spelling or password rotation. Legacy unmanaged references acquire conservative
pins when adopted, including through explicit and cached history pin paths.

`test_legacy_step_workflow.py` executes args-only input through the real Temporal
sandbox and replays a history generated by the frozen baseline workflow. The
`step-activity-policy-v1` patch preserves baseline automatic activity IDs and
timeouts. Handoff submission fingerprints keep the original args-only shape,
so reattaching an already-reserved key does not conflict after an upgrade.
Malformed identity fields fail once with a non-retryable application error.

### 5. Retention and garbage collection

`test_artifact_scope.py` retains the four original parent data-loss regressions:
foreign registry, multiple roots, unmanaged republish during retirement, and
legacy unmanaged adoption. One root has one persistent registry authority;
unsafe mixed writers fail before acknowledgement. Unbound readers remain valid.

`test_artifact_authority.py` and `test_retention.py` cover root races, pins,
physical-unlink acknowledgement, committed retirement/restart, rollback,
SQLite/PostgreSQL publisher concurrency and dry-run behavior. Identity and
deduplication tombstones are retained. Expired checkpoints raise
`RetentionExpired`; they do not silently execute again.

Native DataFusion outputs retain separate `history:temporal:{key}` and
`history:dbos:{key}` holders. Checkpoint expiration does not release them.
Foreign histories/references are protected only when explicitly pinned. The
collector does not read or mutate vendor engine history tables. Release a
history holder only after all exports represented by that holder are retired.
Legacy pins require explicit release; conservative leaks are preferable to
unproven deletion.

### 6. Payload/history/fanout and resource bounds

`test_bounds.py` covers code-version mismatch, unsupported code origins and
repository-load data, 1 MiB individual and aggregate frontier replies, a
32-step frontier cap, and 40-way fanout split across frontiers.

`test_pool_resolution.py` and `test_pool_exclusion.py` use resolved step metadata
for aliases, nested graphs, dynamic outputs and legacy concurrency tags. Pool
cache entries are instance-scoped and capped at 512 (`test_pool_cache_scope.py`).
Storage incapable of enforcing declared pools is rejected before work starts.

`test_step_heartbeat.py` exercises real long-running/pool-waiting activities,
executor saturation, control-plane headroom and three-contender admission.
Overflow retries in workflow time with bounded backoff, not the three-attempt
business/infrastructure failure budget. DBOS waiter capacity is derived from
its actual executor budget, including nonblocking admission at one thread.

`test_dbos_capacity.py` and `test_dbos_queue_policy.py` cross continuation
boundaries under eight executor threads and fill control capacity while pushed
compute still progresses. Async orchestration does not hold executor threads
while awaiting child workflows. Caller-chosen foreign queues remain the
caller's responsibility.

### 7. Operations and reproducibility

Status reports local schema/binding counts without migration or network access.
Health checks the backend and each binding; reconciliation isolates per-binding
errors and records terminal application to Dagster once.

Mise pins tools; uv locks dependencies. Local, PostgreSQL and verify-full lanes
are distinct. Final acceptance must run complete combined collection, an
isolated DBOS run, then combined collection again on the same database to prove
order independence. Test clients have owned-process deadlines so a regression
fails instead of hanging indefinitely.

## Superseded failures and why they matter

Earlier candidate evidence is not final acceptance. Parent regressions exposed
GC namespace loss, invalid pool lookup, DBOS executor and queue deadlocks,
missing heartbeat context, cross-namespace DDL races and an args-only handoff
KeyError. Those produced real red tests before fixes.

The preceding combined lane failed two fixed-name DBOS tests while isolated
reruns passed. The first parent full run after isolating those identities had
174 passes, one queue-test failure and one expected SQLite lane skip. The queue
test allowed its parent to complete before asserting cancellation; explicit
waiter release removes that race. Neither failed run is presented as green.

## Deployment and upgrade limits

- This is local/self-hosted hardening, not universal production certification.
- Worker code, Dagster storage and IO outputs must be available consistently.
  Reliable shared-filesystem flock semantics are required for fences.
- Effects inside interrupted steps can repeat. Exactly-once external effects
  require application idempotency.
- Keep compatible workers for existing engine histories. Older DBOS source
  hashes do not replay on a different registered workflow set. CLI workers in
  one DBOS application must use consistent code and registration flags.
- Temporal patch markers preserve covered baseline command sequences; old
  pre-heartbeat activities keep their original timeouts.
- Parent/caller cancellation is cooperative, not a promise to preempt arbitrary
  synchronous or external code immediately.
- Pools are step slot admission, not a general fair scheduler. Admission wait
  and workflow-history bounds are explicit implementation limits.
- The repository does not provide a production Temporal frontend, certificate
  rotation, HSM integration, OAuth, tracing or an alerting platform.
- Retention horizons require operator ownership/release decisions. Engine
  history and unregistered foreign references cannot be inferred from age.
