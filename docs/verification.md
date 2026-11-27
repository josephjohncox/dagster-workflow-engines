# Verification

`mise run verify` runs two gates. Neither is a claim about the whole system.

| Task | What it does |
| --- | --- |
| `verify:types` | `ty check` over the project, then `tests/test_type_fixtures.py`: the negative fixtures in `tests/type_fixtures/negative_roles.py` must be rejected with exactly the diagnostics marked on their lines. |
| `verify:proofs` | Installs the hash-pinned verifier (`verify:setup`), builds the wheels, then `scripts/verify_proofs.py --dist ...`, `scripts/check_sql_mutants.py`, and the runtime tests for each proved path. |
| `verify:setup` | Creates `.verify/nagini` (Python 3.13) and installs `verification/nagini.lock.txt` with `--require-hashes --no-deps`. It never touches the project environment. |

`verify:proofs` needs a JDK 17. Set `JAVA_HOME`, or on macOS have one that
`/usr/libexec/java_home -v 17` finds. The runner rejects any other major version.

## What is proved

Nagini 1.3.1 (Viper/Silicon from the wheel, Z3 from the `z3-solver` pin, mypy 1.5.0,
JPype 1.7.1) verifies four files. They are listed with their production call sites
and semantic mutants in `verification/proofs.json`; the runner reads that file.

| Target | Verified symbols | Production call site | What is proved |
| --- | --- | --- | --- |
| `retirement-classification` | `published_retirable`, `pending_retirable` in `workflow_ipc/retirement_policy.py` | `retention._classify_files` | A name is retired only if every guard holds (managed, not pinned, not referenced, no active lease, enabled and satisfied horizon, no legacy block; for pending names an expired recorded lease), and is retired whenever they all hold. |
| `outbox-dispatch` | `dispatch`, `receipt_acceptable` in `workflow_ipc/outbox_protocol.py` | `mailbox.dispatch_one`, `receipts.require_durable` | `ack` is called only after `confirm` (the receipt check) returned, never after an exception; a failure of `send` or `confirm` calls `retry` before the exception leaves, unless the release itself fails; a send result is accepted only if it is a `Receipt`, for this message, with `durable` exactly true, and is accepted whenever all three hold. This covers `dispatch_one`; a caller that acknowledges a delivery with `Mailbox.ack` directly is outside it. |
| `reservation-delivery` | `settle_reservation`, `deliver` in `dagster_workflow_engines/reservation_protocol.py` | `Bindings.reserve`, `Coordinator._deliver` | A read-back row with another digest is refused and the ID stored first is returned, not the derived one. A reservation recorded as sent is not sent again; the local record follows an engine call that returned; no record without one. |
| `retirement-recheck-unlink` | `finish_entry` in `workflow_ipc/retirement_steps.py` | `retention.finish_retired_artifacts` | `unlink` is invoked only after a recheck that found the digest clear, and a digest found live is only reverted to published. Stage 4 means the unlink step returned: a missing or unsafe file is a no-op there, so it is not a claim that bytes were removed or that the recheck predicate is complete. |

There is no `Requires(False)`, `Assume` or `Refute`; the runner rejects them.
Input combinations are unrestricted for the two decision functions, and the
unit tests show exactly one retirable input for each, so the postconditions are
not vacuous.

### Ports: what the proof assumes

`dispatch`, `deliver` and `finish_entry` are verified over a port class
(`OutboxPort`, `DeliveryPort`, `RetiredEntryPort`) whose methods carry only
contracts (`@ContractOnly`). Each has an integer `stage` field. The verified
function is proved to call the methods in a legal order given those contracts.
The runtime adapters (`mailbox._OutboxDispatch`, `core._ReservedDelivery`,
`retention._RetiredEntry`) subclass the port, keep a real `stage`, raise
`RuntimeError` when a method is called out of order, and move `stage` only after
the effect succeeded. The adapter tests check that behaviour; Nagini does not
verify the adapters, so the port contracts are trusted. The runner lists every
`ContractOnly` method as a trusted port contract and rejects such a method
outside a declared port.

Three things are deliberately not claimed. The ports prove ordering, not that
the effect did what its name says: that `require_durable` rejects a bad receipt is
proved only for the decision `receipt_acceptable`, and the receiver's claim of
durability is trusted. `deliver` does not prove the engine received the request:
stage 0 after a failure means only that no engine call returned here. And
`finish_entry` takes the recheck predicate (`_digest_still_live`) as given.

## Gate behaviour

The runner accepts a proof only if Nagini exits 0, writes nothing to stderr, and its
complete stdout is exactly `Verification successful` followed by
`Verification took N seconds.`; a success banner followed by `UNKNOWN`, skipped
obligations, warnings or errors fails. It also checks that the installed
`z3-solver` and the `z3` executable match the lock's pin for this architecture
(4.16.0.0 on arm64/aarch64, 4.8.7.0 elsewhere). Linkage is by name: it shows the
production function imports and calls the proved symbol, and the runtime
patch-and-observe tests show the call is reached.

## Tested, not proved

`Mailbox._finish` stays one atomic `UPDATE ... WHERE token=? AND done=0 AND
lease_until>? RETURNING`. `scripts/check_sql_mutants.py` edits a temporary copy of
the source (`verification/sql_mutants.json`) to ignore the token, ignore the
deadline, or accept the deadline instant, and requires
`tests/test_receipts.py::test_lease_is_stale_exactly_at_its_deadline` to fail each
time while the unmodified copy passes. That test covers a lease that expired
unreplaced and a stale holder after a reclaim separately. The deadline is read
before the transaction, so no exact freshness at commit is claimed. The `done=0`
predicate is redundant with the token (acknowledging clears the token) and no test can
detect its removal, so it is not mutated. The SQL mutants run on SQLite unless
`POSTGRES_TEST_DATABASE_URL` is set; set it to run them on PostgreSQL as well.

## Mutants

Each target lists edits applied to temporary copies of the shipped source:
dropping a guard, swapping or removing a step, returning the wrong value. The
runner requires Nagini to exit non-zero with `Verification failed` and the named
`Postcondition ... might not hold` or `The precondition of method ... might not
hold` diagnostic. A translation or type error does not count, and neither does a
mutant that verifies. These edits exist only in the JSON; nothing expected to fail
sits in the source tree that ruff or ty check.

## Fail-closed behaviour

The runner fails on a missing environment, wrong pinned version, wrong Java major
version, timeout, nonzero exit, any output other than `Verification successful` as
its first line, stderr output, a mutant that verifies, or a mutant rejected for
another reason. `tests/test_verify_proofs.py` exercises these with stand-ins and
without the JVM.

## Runtime annotation seam

Nagini recognises contract calls by function name (`Requires`, `Ensures`,
`Exsures`, `Acc`, `Result`, ...). The upstream `nagini_contracts` package is part of
the roughly 80 MB verifier wheel and its stubs are not safe to call (`Result()`
returns `None`). So `workflow_ipc/proof_annotations.py` defines inert functions with
the upstream names. Nagini analyses that file as ordinary code, so `Result()` is
typed `bool` and `ResultT` returns `str`; generic helpers crash the translator, and
the file avoids PEP 695 syntax that Nagini's mypy 1.5 cannot read.

This is ordinary Python: the contract calls still run, and still evaluate their
arguments, every time a verified function or a port method is entered. They return
`True` and are never used as a decision. Their arguments must therefore be safe to
evaluate; the proved modules only read `stage` fields that the adapters always
have, and constructors carry no contract (Nagini grants field permissions to a
constructor on its own). The abstract port methods are never called, because the
adapters override all of them.

The runner checks that every name defined in the seam is a name of the pinned
upstream `nagini_contracts.contracts` module, that each built wheel contains the
verified bytes of the proved files and their call sites, and that no wheel requires
nagini, jpype, z3 or mypy. `nagini_contracts` is not imported at runtime. No
upstream (MPL-2.0) file is copied.

## Trusted computing base and assumptions

- Nagini, Viper/Silicon, Z3, mypy 1.5.0 and the JVM are trusted. Only a small,
  simple subset of Python is used: integer and boolean fields, `str` equality,
  one `try`/`except`, no loops.
- Every proof is over a function and port contracts. That a decision's inputs
  (`managed`, `pinned`, `referenced`, `expired_lease`, `aged`, `blocked`, the
  stored digest and ID, the receipt) describe the current database, directory and
  clock, that the SQL gathering them is right, and that the adapters meet their port
  contracts are assumptions, tested but not proved.
- `finish_entry` is entered with a port whose row was selected as retired with the
  unlink acknowledgement recorded, under the root lock and the open transaction.
  That precondition belongs to the caller (`finish_retired_artifacts`) and is checked
  only by tests.
- Not covered: the recheck predicate `_digest_still_live` (it also considers digest
  and filename lease aliases), the first phase of `finish_retired_artifacts` that
  records the acknowledgement, unlinking `.pending-` names of retired leases, the
  unlink path's confinement to the root, root fencing, `publish(bound=True)` (it
  checks that a fence exists, not that two callers agree on its authority) and
  `finish_retired_artifacts` not taking the PostgreSQL reference-table share locks
  that planning takes. No claim is made about concurrent, newly registered
  references that are not yet pinned. Dry-run can initialise the registry, so no
  zero-write claim holds.
- The SQL `UPDATE ... WHERE` guards and the retire-then-unlink ordering are
  unchanged by this work.
- A checkpoint race was found and fixed: a concurrent loser that returned the
  winner's checkpoint with `retain_history=True` did not pin it for its own history
  scope (`tests/test_history_pin_race.py` reproduces it with a barrier). The loser
  now pins the returned result under the locks it already holds. Only that path is
  covered.

## Platforms

The complete gate passed on macOS arm64 with Python 3.13.18, Temurin JDK 17,
and `z3-solver` 4.16.0.0. It also passed on native Linux x86_64 with
`z3-solver` 4.8.7.0 in [Actions run 45790272384](https://github.com/josephjohncox/dagster-workflow-engines/actions/runs/45790272384)
for commit `d1a3cc1`: all four proof targets verified and all 32 mutants were
rejected. That is evidence for the named commit and toolchains, not for every
platform or a later change to a verified function.
