# Try the failure and recovery paths

These examples use real Dagster, DataFusion, and Arrow Flight code. They use
synthetic answers, not a model API. Nothing approves or deploys a real release.

| Try this | What you can observe |
| --- | --- |
| [Catch a hidden regression](#catch-a-hidden-regression) | A candidate fixes one answer and breaks another. Both versions score 2 of 3, but the release check returns `HOLD`. |
| [Lose a receipt and recover](#lose-a-receipt-and-recover) | The receiver commits a message, the sender misses the receipt, and a retry does not add a second inbox entry. |
| [Watch a run finish after Dagster stops](#watch-a-run-finish-after-dagster-stops) | An isolated process test kills Dagster during mapped work. The engine finishes the job. |

## Catch a hidden regression

You have a candidate model that performs as well as the baseline on the
aggregate. That number does not tell you whether the candidate broke a case
that previously worked. Compare the cases before you decide whether to ship.

This demo joins two pieces of work:

1. An allowlisted tool request starts a Dagster job. The engine runs one mapped
   step per case. Each step records the baseline and candidate results. A final
   step writes the rows to a shared Arrow file and records its URI and checksum.
2. A native DataFusion stage reads that file and checks for regressions. The
   workflow receives an artifact reference, not the table. The stage commits
   the report and returns its artifact reference.

Start with the [local service setup](local-development.md), not the basic
walkthrough's environment file. Use fresh demo storage. Choose DBOS with SQLite
or Temporal. Start the worker with `--targets-module examples.targets --datafusion`
and keep Dagster running. Export `DATAFUSION_DATABASE_URL` and
`DATAFUSION_ARTIFACT_ROOT` in every terminal. The job and report stage share
that database and artifact directory.

In the client terminal, run the evaluation and stop at the handoff:

```sh
mise run example:release-gate -- --backend dbos --key release-42 --evaluate-only
```

Use `--backend temporal` if you started Temporal. This prints
`dagster_run_id` and `score_artifact`. In Dagster, open that run and inspect
`compare_answers[refund]`: it passed in the baseline but failed in the candidate.
The `publish_scores` step records the `score_artifact` reference used next.

Now run a new client with the **same key** and omit `--evaluate-only`:

```sh
mise run example:release-gate -- --backend dbos --key release-42
```

The client finds the original run and reads its artifact reference from the
event log. It submits the report stage and prints this `summary`:

```json
{
  "baseline_passed": 2,
  "candidate_passed": 2,
  "cases": 3,
  "decision": "HOLD",
  "regressions": 1
}
```

Run the command again. The Dagster run ID and both artifact references match.
There is no second evaluation run. The report reuses the original stage
submission and its committed result.

The CLI starts the report only when you run the second command. It does not
schedule work while it is absent. To make the full sequence advance without a
client, put both steps in a durable parent workflow. Reuse the same key only
with the same dataset, model versions, and scoring policy. This fixture uses a
phrase check, not a model-quality benchmark.

Source: [mapped job](../examples/release_gate_job.py),
[client and report SQL](../examples/release_gate.py).

## Lose a receipt and recover

An evaluation reporter sends `HOLD` to a second service. The receiver commits
the notification, but the sender does not see a receipt. If the sender gives
up, it may lose work. If it creates a fresh message on retry, it may deliver
the notification twice.

From the repository root, run `mise trust`, `mise install`, and `mise run setup`
if needed. Then run:

```sh
mise run example:lost-receipt
```

The demo starts a loopback Flight server and uses separate SQLite files for the
outbox and inbox. It sends the message through real Flight, then discards the
receipt in the client before the dispatcher sees it. It closes both endpoints,
reopens the same databases, and retries the stored envelope. Expected output:

```json
{
  "flight_sends": 2,
  "message_id": "release-42/report",
  "payload": {"decision": "HOLD", "regressions": 1},
  "receiver_deliveries": 1,
  "sender_pending": false
}
```

Two sends lead to one inbox entry because the retry uses the same message ID
and payload. The successful receipt lets the sender acknowledge the outbox.
The consumer claims and acknowledges the inbox entry separately. If the
consumer crashes before that acknowledgment, work can be retried. Make its
external effects idempotent.

[The demo](../examples/lost_receipt.py) deletes its own temporary files after
it finishes. It simulates a lost receipt and a server reopen. It does not kill
any process or disable a network connection. It uses the durable inbox, not
[direct Flight delivery](interfaces.md#direct-receipt).

## Watch a run finish after Dagster stops

Use the [daemon-loss test](../tests/test_daemon_e2e.py) as a recovery lab. After
workspace setup, run it on macOS or Linux:

```sh
mise run test:local -- tests/test_daemon_e2e.py -v
```

It creates its own Dagster instance and worker services. It waits for two
mapped steps to start, then kills **only its own Dagster processes**. The engine
worker finishes those steps and runs the collect step. The test checks the
successful run and step events for Temporal and DBOS. It does not stop your
local development services. This is recovery from process loss, not loss of
Dagster storage or shared files.
