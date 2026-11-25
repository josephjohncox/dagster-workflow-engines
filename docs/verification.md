# Verification

`mise run verify` runs two gates. Neither is a claim about the whole system.

| Task | What it does |
| --- | --- |
| `verify:types` | `ty check` over the project, then `tests/test_type_fixtures.py`: the negative fixtures in `tests/type_fixtures/negative_roles.py` must be rejected with exactly the diagnostics marked on their lines. |
| `verify:proofs` | Installs the hash-pinned verifier (`verify:setup`), builds the `workflow-ipc` wheel, then `scripts/verify_proofs.py --dist ...`, then the runtime tests `tests/test_retirement_policy.py` and `tests/test_verify_proofs.py`. |
| `verify:setup` | Creates `.verify/nagini` (Python 3.13) and installs `verification/nagini.lock.txt` with `--require-hashes --no-deps`. It never touches the project environment. |

`verify:proofs` needs a JDK 17. Set `JAVA_HOME`, or on macOS have one that
`/usr/libexec/java_home -v 17` finds. The runner rejects any other major version.

## What is proved

Nagini 1.3.1 (Viper/Silicon from the wheel, Z3 from the `z3-solver` pin, mypy 1.5.0,
JPype 1.7.1) verifies `workflow_ipc/retirement_policy.py`, the file the collector
imports and calls:

- `published_retirable(managed, pinned, referenced, active_lease, horizon_enabled, aged, blocked)`
  returns true only if the digest is managed, not pinned, not referenced, has no
  active lease, has an enabled horizon, is old enough and is not blocked, and it
  returns true whenever all of those hold.
- `pending_retirable(active_lease, expired_lease, horizon_enabled, aged, blocked)`
  returns true only for a recorded expired lease that is not active, with an enabled
  and satisfied horizon and no block, and returns true whenever they all hold.

There is no `Requires`, no `Assume`, and no externally asserted postcondition.
Every input combination is accepted. The unit tests show that exactly one input
combination of each function is retirable, so the postconditions are not vacuous.

`retention._classify_files` calls both functions for every managed published name
and every `.pending-` name, under the locks it already holds. The runner checks by
AST that `retention.py` imports and calls them. Tests monkeypatch the names
in `retention` and observe the scanner's output follow them, and run the real
`commit_retention` plan on a SQLite database (and on PostgreSQL when the lane is
enabled).

## Mutants

`verification/proof_mutants.json` lists 11 edits applied to temporary copies of the
shipped source: dropping each guard, ignoring the age, and never retiring. The
runner requires Nagini to exit non-zero with `Verification failed` and the
named `Postcondition ... might not hold` diagnostic. A translation or type error does
not count, and neither does a mutant that verifies. These files exist only in the
JSON; nothing expected to fail sits in the source tree that ruff or ty check.

## Fail-closed behaviour

The runner fails on a missing environment, wrong pinned version, wrong Java major
version, timeout, nonzero exit, any output other than `Verification successful` as
its first line, stderr output, a mutant that verifies, or a mutant rejected for
another reason. `tests/test_verify_proofs.py` exercises these with stand-ins and
without the JVM.

## Runtime annotation seam

Nagini recognises contract calls by function name (`Ensures`, `Implies`, `Result`).
The upstream `nagini_contracts` package is part of the roughly 80 MB verifier wheel
and its stubs are not safe to call (`Result()` returns `None`). So
`workflow_ipc/proof_annotations.py` defines four inert functions with those names.
Nagini analyses that file as ordinary code, so `Result()` is typed `bool`, as the
verified functions return `bool`. The runner checks that every name defined there is
a contract name known to the pinned upstream release, that the built wheel contains
the verified bytes of `retirement_policy.py`, `proof_annotations.py` and
`retention.py`, and that the wheel requires none of nagini, jpype, z3 or mypy.
`nagini_contracts` is not imported at runtime. No upstream (MPL-2.0) file is
copied.

## Trusted computing base and assumptions

- Nagini, Viper/Silicon, Z3, mypy 1.5.0 and the JVM are trusted. Nagini has
  known unsupported Python features; only a small, simple subset is used here.
- The proof is about the decision over its inputs. That `managed`, `pinned`,
  `referenced`, `active_lease`, `expired_lease`, `aged` and `blocked` describe the
  current database and directory, that stat and clock readings are right, and that
  the SQL used to gather them is right are assumptions, tested but not proved.
- Not covered: unlink safety, the final recheck `_digest_still_live` (a different
  predicate that also considers digest and filename lease aliases), root fencing,
  `publish(bound=True)`, history pins and PostgreSQL snapshot locking. Dry-run
  can initialise the registry, so no zero-write claim holds.
- Requests are sequenced as before: retirement commits before any unlink, and the
  SQL `UPDATE ... WHERE` guards are unchanged by this work.

## Platforms

Executed: macOS arm64, Python 3.13.18, JDK 17.0.21.1 (Temurin), `z3-solver`
4.16.0.0. The lock resolves `z3-solver` 4.8.7.0 on other architectures (Nagini's
own marker). A `linux/amd64` container under emulation installed the lock with
Z3 4.8.7.0 but its run produced no verifier result, so the x86_64 proof is not
established; the `verify` CI job is the intended check and has not been run.
