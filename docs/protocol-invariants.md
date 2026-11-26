# Protocol invariants and trust catalogue

This is the checked interface of the typed core and what each guarantee depends
on. A static type or a frozen object is not evidence of storage durability,
freshness or exactly-once effects; those rows are listed under *Trusted*.

## Interface

| Module | Name | Role |
| --- | --- | --- |
| `dagster_workflow_engines.submission` | `Submission` | Request frozen at construction: workflow, queue and a detached copy of the portable JSON payload, kept as one canonical byte string. `payload` is a new `dict` on each access; `canonical_request`, `digest`, `to_wire`, `from_wire`, `from_persisted`. |
| `dagster_workflow_engines.identity` | `EngineIdentity`, `SubmissionKey`, `ExecutionId`, `RequestDigest` | Distinct `NewType` roles, built only by the checked constructors (`engine_identity`, `submission_key`, `execution_id`, `request_digest`, `execution_id_for`). |
| `dagster_workflow_engines.core` | `Reservation` | A committed binding: `Execution` handle plus the immutable `Submission` it covers. Returned by `Bindings.reserve` and `Bindings.pending`; consumed by `Coordinator.submit` and `Coordinator.reconcile`. |
| `workflow_ipc.receipts` | `Receipt`, `DurableReceipt`, `decode_receipt`, `require_durable` | `Receipt` is the unchanged public two-field receipt. `DurableReceipt` comes only from `require_durable`. |
| `workflow_ipc.mailbox` | `LeaseToken`, `Mailbox._ack_after_durable_receipt` | The outbox acknowledgement takes a `DurableReceipt`; the inbox `ack` is unchanged. |

## Invariants the code enforces

1. A `Submission` is detached: later changes to the caller's dictionaries, or to
   a dictionary obtained from `payload`, never reach the stored body, the digest
   or any send.
2. The stored `request` text and the stored `digest` come from the same byte
   string, which is also the byte string whose parse is sent.
3. For one `(engine, key)` the first reserved execution ID is the only one ever
   used; a second reservation with a different digest raises `ConflictError`.
4. A binding stored by an earlier release is replayed from its own raw body under
   its recorded ID. Recovery does not reserve again, so it never needs to
   reproduce a digest.
5. The local `submitted` bit is written only after the engine call returns. It
   does not say the engine did not accept: `0` means this system never saw the
   call return, and the engine may already hold the execution. A reserved ID plus
   a backend that rejects ID reuse is what makes the next send safe.
6. An outbox item is acknowledged only after `require_durable` accepted a
   `Receipt` of exactly the type, message ID and `durable is True`. The lease
   completion remains one atomic `UPDATE ... RETURNING` on token, `done=0` and an
   unexpired deadline.
7. `Execution` fields and `LeaseToken` are separate static roles; mixing them is
   rejected by `ty` (`tests/type_fixtures/negative_roles.py`, checked by
   `tests/test_type_fixtures.py`).

## Trusted, not proved here

- Database ACID behaviour, uniqueness, isolation, and the exact semantics of the
  conditional lease update, on both SQLite and PostgreSQL.
- Engine ID retention and its duplicate/conflict policy. Temporal and DBOS
  de-duplicate by ID only while they retain the history.
- The authenticated receiver's claim that `durable` means a committed inbox row.
- Wall-clock reads: the lease deadline is compared with a time sampled before
  the transaction.
- `NewType` and annotations: they separate names for checked callers. They do not
  authenticate a value read from a database or SDK, and a private constructor is
  not a security boundary against code in the same process.
- Artifact lifecycle capabilities (staged, provisionally published, committed
  retirement) are not separate types; the unlink step is ordered by a verified
  function over a port, not by a type. See `docs/artifact-authority.md`.
- Proved with Nagini, over port contracts and observed facts only (see [verification](verification.md)): retirement classification, the outbox dispatch order and receipt gate, reservation settlement and delivery order, and the recheck-then-unlink order. The lease-completion SQL and the recheck predicate are tested, not proved.
