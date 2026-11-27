# Continuous integration

`.github/workflows/ci.yml` defines four independent Ubuntu jobs. It runs on
`push`, `pull_request` and `workflow_dispatch`, with `permissions: contents: read`
and a concurrency group that cancels obsolete runs of the same ref or pull request.
Current execution results are in [GitHub Actions](https://github.com/josephjohncox/dagster-workflow-engines/actions/workflows/ci.yml).
The workflow definition alone is not evidence of a passing run. Every command
below uses a repository `mise` task, `uv` or `docker compose`, so it can be run locally.

Actions are pinned to commit SHAs (tag commits verified through the GitHub API; the `actions/setup-java` tag commit was read with `git ls-remote --tags` because the API rate limit was exhausted):

| Action | Tag | Commit |
| --- | --- | --- |
| `actions/checkout` | v7.0.1 | `3d3c42e5aac5ba805825da76410c181273ba90b1` |
| `jdx/mise-action` | v5.3.0 | `924e7c586e33d7d4bae9c14e26c5d22e2beb6e78` |
| `actions/setup-java` | v6.3.0 | `d1374f8ac74474200d16ef8ecee22c7ae7a51880` |

Checkout does not persist credentials. Nothing is released, uploaded or signed.

## Jobs

| Job | Timeout | Commands |
| --- | --- | --- |
| `quality` | 30 min | `mise run setup`, `uv lock --check`, `mise run check`, `mise run build`, `mise run check:dist` |
| `local-native` | 60 min | `mise run setup`, `mise run test:local` |
| `verify` | 30 min | `mise run setup`, `mise run verify` with a Temurin 17 JDK; see [verification](verification.md) |
| `postgres` | 45 min | `mise run setup`, `mise run dev:postgres`, `mise run test:postgres`, then always `docker compose down --volumes` |

`mise run check` is lint, format check, `ty` and the unit tests
(`pytest -m 'not integration'`). `test:local` runs the Temporal and DBOS/SQLite
matrix. `test:postgres` runs `(postgres or dbos) and not verify_full` against the
compose PostgreSQL. The final `down --volumes` removes only the container and
volume created by that job's runner.

## Distribution check

`mise run check:dist` runs `python scripts/check_distributions.py dist LICENSE`
after `mise run build`. It uses only the standard library, reads archives in memory
and extracts nothing. For `workflow-ipc`, `datafusion-workflows` and
`dagster-workflow-engines` it requires exactly one wheel and one sdist, and checks:

- the root `LICENSE` is byte-identical in each (`dist-info/licenses/LICENSE` in
  wheels, `<name>-<version>/LICENSE` in sdists);
- the wheel metadata has `License-Expression: Apache-2.0` and the expected name;
- the wheel contains `<package>/py.typed`;
- no mandatory `Requires-Dist` on `dagster`, `temporalio` or `dbos` in
  `workflow-ipc` and `datafusion-workflows`, or on `temporalio` or `dbos` in
  `dagster-workflow-engines`. A requirement is optional only when its entire
  marker is `extra == 'name'` (either quote style). Any other marker, including
  `extra != 'name'`, compound markers that mention an extra, or anything
  unrecognized, is conservatively treated as mandatory.

A missing or empty `dist/`, a missing, duplicate or malformed archive, and any
failed check exit non-zero with a message per problem. The tests are in
`tests/test_distribution_checks.py` and build small fake archives.

## Not covered

- TLS `sslmode=verify-full` PostgreSQL cases (marker `verify_full`) are excluded by
  `test:postgres`, because the compose database has no TLS. They need a separate
  caller-provided TLS database, so a lane with that infrastructure is still required.
- CI uses Ubuntu. Separate local acceptance also ran on macOS arm64. The suite
  assumes a POSIX filesystem. Processes that share state need a shared filesystem
  with reliable locks. These runs do not establish support for network filesystems.
- CI checks built distributions for structure and proof-source parity. It does
  not install them in a clean environment. In a separate local check for
  `d1a3cc1`, all three wheels installed and imported in a fresh environment
  without verifier packages.
