# Run an AI evaluation, an agent tool, or a data pipeline

These examples use three [sample support answers](../examples/evaluation_fixture.py).
The phrase check passes two of them. It needs no model API key or GPU. To use
verdicts from your own evaluator, start with the [release check](advanced-examples.md).

| Situation | Start here |
| --- | --- |
| A job has hours of work left when its Dagster run worker stops | [AI evaluation batch](#ai-evaluation-batch) |
| The caller cannot tell whether its request started a Dagster job | [Agent tool call](#agent-tool-call) |
| An expensive first query finished, but the final report failed | [SQL and Substrait pipeline](#sql-and-substrait-pipeline) |

Run any example on its own. The [agent tool walkthrough](walkthrough.md) takes
you from setup to a second call that returns the same Dagster run ID.

## AI evaluation batch

A nightly evaluation fans out over a dataset. A deploy stops the Dagster run
worker before the last group finishes. You need someone to schedule the collect
step, not just workers that can finish the tasks they already have.

Give the graph to Temporal or DBOS for that run. The example shows the mapped
steps and collect in the original Dagster run. The [daemon-loss lab](advanced-examples.md#watch-a-run-finish-after-dagster-stops)
checks what happens when Dagster goes away during the job. If your Dagster run
worker already stays available or its recovery meets your needs, keep it.

1. Follow [local service setup](local-development.md) with Temporal. For DBOS,
   use the DBOS setup and replace `temporal` with `dbos` below.
2. In a terminal with the same environment, submit the evaluation job:

   ```sh
   mise exec -- uv run --all-packages --all-extras --locked \
     python -m examples.submit pushdown --backend temporal \
     --target evaluate --key evaluation-fixture-v1 --wait
   ```

3. Read `run_id` from the CLI's first JSON line. Open <http://127.0.0.1:3000>
   and find that run under `evaluation_job`. The event log shows three mapped
   `score_case` steps and a `summarize_evaluation` output with `cases=3`,
   `passed=2`, and `failed=1`. The run's `SUCCESS` means the evaluation ran.
   It does not mean every answer passed.
4. Run the same command again. It returns the same execution and run IDs.

[The job](../examples/evaluation_job.py) emits one case ID per mapped step. The
engine schedules the steps and then the collect step. Dagster records their
progress. A worker still needs the same code, Dagster storage, and shared outputs.

For a real batch, read an immutable snapshot of prompts and generated answers.
Log dataset, model, and scoring-policy versions with the run. Use a new
submission key when any of those changes. Make provider calls in step or
activity code, outside replayed workflow code. A retry can call a provider twice
unless that operation has its own idempotency or durable result cache.

If you already have a workflow that dispatches inference, use
[existing-workflow delegation](interfaces.md#dagster-delegation) rather than
moving it into a new Dagster graph. If only one step needs engine-backed
execution, use [step handoff](local-development.md#individual-step-handoff).

## Agent tool call

An agent asks for a warehouse refresh before answering a question. The request
times out after Dagster accepts it. If the tool retries by launching again,
you can pay for two rebuilds and still have to work out which result to use.

The tool keeps one call ID for the requested rebuild. Retry by that ID to get
the original run. The server maps the tool to an approved job, so the agent
does not choose a code location or import path. A direct Dagster call is enough
if your application already handles duplicate requests and does not need the
engine to wait for the job.

1. Start the same [local services](local-development.md). Keep the Dagster
   daemon running so it can launch queued runs.
2. Run the [tool client](../examples/agent_tool.py). The CLI plays the role of
   the application server that handles a tool call. No agent framework is needed.

   ```sh
   mise exec -- uv run --all-packages --all-extras --locked \
     python -m examples.agent_tool --backend temporal --call-id ticket-42-eval
   ```

3. The tool returns JSON with a Dagster `run_id` and `status: "SUCCESS"`.
   Repeat the command to see the same run ID. Do not mint a new call ID on retry.
4. To return a run ID without waiting for the job, use a new call ID:

   ```sh
   mise exec -- uv run --all-packages --all-extras --locked \
     python -m examples.agent_tool --backend temporal --call-id ticket-43-eval --launch-only
   ```

   Repeat that call with the same flag and ID. Changing the wait policy under
   an existing tool call ID is a different request.

The tool always names `evaluate` in the operator's
[allowlist](../examples/targets.py). The engine's `dagster.trigger.v1` workflow
submits the job to Dagster's queue. `--launch-only` waits for that submission,
not for a result from the job. The default mode waits for a terminal Dagster
status inside the engine workflow. The CLI's two-minute wait is only a client
timeout. It does not cancel a run. Reattach with the same ID if the client exits.
In wait mode, a failed or canceled Dagster run makes the CLI exit with an error.
Retrying the same call does not start a replacement run. Check the original run
in Dagster and use a new call ID only for an intentional rerun.

The reverse trigger derives its run ID from the Dagster deployment and submission
key. Switching engines alone does not make a new run. Use separate Dagster homes
and binding databases to compare the two backends.

In an agent application, authorize the tool call **before** it reaches the
worker. Keep the call ID in application storage and scope it to the tenant and
operation. Validate tool parameters against an allowlist. Return a small status
or artifact reference to the agent instead of putting the whole result in the
conversation. The demo has no user authentication or approval service. Use the
[reverse-trigger contract](design.md#reverse-triggers) to choose a cancellation
policy for your own tool.

## SQL and Substrait pipeline

A report job scans and normalizes a large Parquet export. The process stops
before it writes the report. If the normalized result lived only in memory,
you have to pay for the scan again.

The local example saves the first stage so a retry can start with its output.
It does not need Dagster or a workflow engine. If one SQL query is already
cheap to rerun, keep it as one query. Use the Substrait path when a separate
query builder sends the plan it wants you to run. If you write the query here,
SQL is enough.

1. From the repository root, run `mise trust`, `mise install`, and
   `mise run setup`. You do not need Docker, Dagster services, or an engine worker.
2. Run the [local pipeline](../examples/evaluation_pipeline.py):

   ```sh
   mise run example:pipeline -- --key evaluation-report-v1
   ```

3. Check `summary` and `report` in the JSON output. The path below uses a
   placeholder for the repository directory:

   ```json
   {
     "report": {
       "format": "arrow",
       "sha256": "4fccd4eb7654c6c86fc9cab35b7b95c00a8bf080af6dce7d48bbf85c904e4886",
       "uri": "file:///path/to/repo/.state/evaluation-pipeline/artifacts/4fccd4eb7654c6c86fc9cab35b7b95c00a8bf080af6dce7d48bbf85c904e4886.arrow"
     },
     "summary": {"cases": 3, "failed": 1, "passed": 2}
   }
   ```

4. Run the command again with the same key and state directory. Compare
   `report.uri` and `report.sha256`: both stay the same. The
   [retry test](../tests/test_use_case_examples.py) checks that the example
   does not compile a new plan or rerun either committed query.

The first stage uses SQL to normalize the Arrow input. The second reads that
output using a serialized Substrait logical plan. The example saves the plan
bytes once under `.state/evaluation-pipeline/`. Identical SQL can produce
different serialized plans, so recompile only for new work. Keep the saved
plan, `checkpoints.db`, and `artifacts/` together when you restart. Use
`--state-dir` for an independent copy of this example.

A query that stops **before** its checkpoint commits runs again. A query that
has committed can be reused. This is not mid-query resume. Changing the graph,
plan bytes, or input references under the same pipeline key raises a conflict.
Use a new key for new work. In an engine workflow, pass artifact references
between steps and let the engine handle retries around each stage. The local CLI
itself has no background scheduler.

See [DataFusion interfaces](interfaces.md#datafusion-sql-and-serialized-plans) for version checks,
artifact ownership, and the Temporal and DBOS stage wrappers. Use operator-owned
queries or validate generated plans before execution. The runner is not a
sandbox for arbitrary agent-supplied SQL.
