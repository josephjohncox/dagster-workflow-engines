# workflow-ipc

Arrow workflow envelopes, persistent mailboxes, Flight message delivery, and
content-addressed Arrow artifact transfer. Independent of Dagster and workflow
engine SDKs.

- `messages`: versioned Arrow IPC envelope encoding; no pickle.
- `mailbox`: durable receipt, processing leases, deduplication, acknowledgement,
  and outbox dispatch.
- `flight`: explicit durable-inbox and non-durable direct message modes.
- `artifacts`: checksum-verified local/shared Arrow and Parquet references.
- `transfer`: Flight artifact upload/download.
- `database`: file-backed SQLite and optional PostgreSQL adapters.
- `migrations`: transactional namespaced schema versions for the mailbox and artifact registry.
- `publications`: explicit artifact pins, pending leases, and adoption.
- `retention`: dry-run retention. Files are deleted only after a committed retirement of a released publication.

Install the `postgres` extra for PostgreSQL. An acknowledgement of durable
receipt is not an acknowledgement of completed work. External side effects
still need idempotency. Retention never deletes message, binding, or checkpoint
identity rows, and it does not touch Temporal or DBOS history.

Local Flight and SQLite tests run against real implementations. PostgreSQL tests
need a live database. Loopback Flight is plaintext unless `FlightServerSecurity`
is supplied. Remote listeners require TLS and bearer or mTLS authentication
unless `allow_insecure` is set. Retention and migrations cover this package's
tables. Process-kill seams for inbox, claim, outbox, and artifact fsync are
covered by `tests/test_crash_matrix.py`.

See the repository's `docs/interfaces.md` and `docs/design.md`.
