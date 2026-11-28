# Review a support model release

The comparison job finished in Dagster, but the release client stopped before
it wrote the report. When the reviewer comes back, they need these scores,
not a new evaluation or whatever file happens to be latest.

The client saves the verdicts under an artifact reference. Dagster records the
score table it produced. A later call can read that run and finish the report
without asking for another evaluation. In the sample, the candidate improves
from 8 to 10 passes out of 12 but breaks `refund_window`, so the report says
`HOLD`.

The release rule itself is SQL. Run that SQL directly if you already have the
correct score table and do not need to recover the handoff between processes.

## Use an evaluation export

The [sample file](../examples/fixtures/support-release.jsonl) contains synthetic
verdicts in the shape an evaluation runner can export. To use your own results,
join the baseline and candidate verdicts by case ID. Save one JSON object per
line, without prompts or answers:

```json
{"case_id":"refund_window","suite":"refunds","critical":true,"baseline_passed":true,"candidate_passed":false}
```

Each case ID must be unique and use letters, digits, or underscores. Use a
nonempty suite name and JSON booleans for the other three fields. The example
reads verdicts. It does not run a model or produce those labels for you.

## Run the check

Follow [local service setup](local-development.md) with fresh demo storage.
The worker needs `--targets-module examples.targets --datafusion`. Export
`DATAFUSION_DATABASE_URL` and `DATAFUSION_ARTIFACT_ROOT` in every terminal.
The basic walkthrough does not set them. Use `--backend temporal` below if
you started Temporal instead of DBOS.

First run the review in Dagster and stop before the report stage:

```sh
mise run example:release-gate -- --backend dbos --key support-rc7 \
  --cases examples/fixtures/support-release.jsonl --evaluate-only
```

The client saves the verdicts in `DATAFUSION_ARTIFACT_ROOT`. The request carries
the Arrow file's URI and checksum. In Dagster, find the `dagster_run_id` and open
`compare_verdicts[refund_window]`. The event shows which version passed and
whether the case is critical. `publish_scores` records a reference to the
finished case comparison table.

Start a new client with the same key and verdict file. Use an existing directory
for the output file.

```sh
mise run example:release-gate -- --backend dbos --key support-rc7 \
  --cases examples/fixtures/support-release.jsonl --output .state/support-rc7-report.json
```

The client reads the score table reference from the original Dagster run. It
passes that reference to a DataFusion stage. The report's `summary` is:

```json
{
  "baseline_passed": 8,
  "candidate_passed": 10,
  "cases": 12,
  "critical_regressions": 1,
  "decision": "HOLD",
  "regressions": 1
}
```

The SQL allows `PASS` if the total does not drop and no critical case goes from
pass to fail. It does not check an absolute quality threshold or deploy anything.

Repeat the second command. The run ID and artifact references should match.
The client reuses the original evaluation and the committed report. If you
change a verdict, use a new key. A changed input under the old key is a conflict.
The report starts only when you run the second command. For unattended work,
put the two submissions in a durable parent workflow.

See the [Dagster job](../examples/release_gate_job.py) and the
[client and report SQL](../examples/release_gate.py).

## Lose a receipt and recover

A release service tells a review queue that a report is ready. The queue commits
its inbox entry, but the connection drops before the sender gets a reply. If
the sender gives up, it cannot tell whether anything reached the queue. If it
retries with a fresh message ID, the reviewer can get a second notification.

Send a notice for the saved report to a local Flight inbox and retry the same
envelope. The notice carries the release key, run ID, decision, and report
reference. A recipient needs access to the artifact store to read the report.

```sh
mise run example:lost-receipt -- --report .state/support-rc7-report.json
```

For just the receipt exercise, omit `--report`. It uses a sample notice and
needs no running services. Set up the workspace first if you have not already.

The [demo](../examples/lost_receipt.py) starts a loopback Flight server. The
receiver commits the message in SQLite. The client discards the receipt before
the sender can acknowledge its outbox entry. The demo opens the same databases
with a new server and client, then sends the original envelope again.

Check these fields in the output: `flight_sends: 2`, `receiver_deliveries: 1`,
and `sender_pending: false`. A retry must keep the message ID and envelope
unchanged. A receipt means the inbox committed the message. The consumer still
has to acknowledge processing. A crash before that step can repeat the work, so
the consumer must handle retries without duplicating its effects.

The demo deletes its temporary databases when it finishes. It drops the receipt
in the client, not on the network. For a transient update that can be lost,
[direct Flight delivery](interfaces.md#direct-receipt) avoids a stored inbox.

## Watch a run finish after Dagster stops

A normal passing run does not tell you whether the engine can schedule the next
step without Dagster. Check that before you make independent execution part of
your restart or deploy plan.

Run the [daemon-loss test](../tests/test_daemon_e2e.py) on macOS or Linux:

```sh
mise run test:local -- tests/test_daemon_e2e.py -v
```

The test starts its own services and waits for two mapped steps. It kills its
Dagster processes, then checks that the engine worker finishes the steps and
runs the collect step. It leaves your services alone. The worker still needs
access to the Dagster database and shared files.
