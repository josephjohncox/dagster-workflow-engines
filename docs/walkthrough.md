# Walkthrough: run an evaluation from an agent tool

Start a local DBOS worker and Dagster. Ask the example tool to score three
synthetic support answers. Inspect the run in Dagster, then retry the tool call
and confirm that it uses the same run.

The command-line client stands in for an agent application. It selects the
approved `evaluate` target. DBOS submits the job to Dagster and waits for it.
Dagster records the run and its steps. The configured launcher hands the run
to a DBOS workflow, which schedules the steps.

You need a checkout of this repository, [mise](https://mise.jdx.dev/), and three
fresh bash or zsh terminals. Use the repository root in each terminal. This local
walkthrough uses SQLite. It needs no Docker, model API key, or Temporal server.

## 1. Set up the workspace

In terminal A, install the tools and the workspace packages:

```sh
mise trust
mise install
mise run setup
```

For your first run, create a state directory for this walkthrough. If you already
completed this setup, skip the block and keep the existing files.

```sh
mkdir -p .state/agent-walkthrough/dagster
cat > .state/agent-walkthrough/env.sh <<'SH'
export DAGSTER_HOME="$PWD/.state/agent-walkthrough/dagster"
export WORKFLOW_DATABASE_URL="sqlite:///$PWD/.state/agent-walkthrough/bindings.db"
export DBOS_DATABASE_URL="sqlite:///$PWD/.state/agent-walkthrough/dbos.db"
export WORKFLOW_DEPLOYMENT=local

walkthrough() {
    mise exec -- uv run --all-packages --all-extras --locked "$@"
}
SH
cp examples/dagster-dbos.yaml .state/agent-walkthrough/dagster/dagster.yaml
```

Each terminal will source this file. The services need the same Dagster home,
bindings database, and DBOS database to agree on which run a call ID names.

## 2. Start Dagster

In terminal A, run:

```sh
. .state/agent-walkthrough/env.sh
walkthrough dagster dev --host 127.0.0.1 --port 3000 -w examples/workspace.yaml
```

Leave terminal A running. Open <http://127.0.0.1:3000> and find `evaluation_job`.
The Dagster daemon in this process launches runs from the queue.

## 3. Start the DBOS worker

In terminal B, run:

```sh
. .state/agent-walkthrough/env.sh
walkthrough python -m dagster_workflow_engines worker --backend dbos \
  --targets-module examples.targets
```

Before continuing, wait for `DBOS launched!` and `Queue: dagster__control` in
terminal B. On first start, the worker must create the SQLite tables.
Leave terminal B running.

[The target list](../examples/targets.py) maps `evaluate` to `evaluation_job`.
The client cannot use a request to add a target.

## 4. Call the tool and inspect the run

In terminal C, run:

```sh
. .state/agent-walkthrough/env.sh
walkthrough python -m examples.agent_tool --backend dbos --call-id walkthrough-eval-1
```

The client waits for the Dagster run. On success, it prints JSON like this:

```json
{"finished": true, "run_id": "<your-run-id>", "status": "SUCCESS"}
```

Find that run ID in the Dagster UI. Look for three mapped `score_case` steps.
In the run's event log, find the `summarize_evaluation` output metadata:

| Field | Value |
| --- | ---: |
| `cases` | 3 |
| `passed` | 2 |
| `failed` | 1 |

`SUCCESS` means the job scored the answers. It does not mean every answer passed.
The fixture uses a phrase check, not a model or a quality benchmark.

## 5. Retry the same call

In terminal C, run the same command again:

```sh
walkthrough python -m examples.agent_tool --backend dbos --call-id walkthrough-eval-1
```

Compare the returned `run_id` with the first one. It must match. Refresh the
Dagster run list. The retry did not add a run.

This is the recovery check: a new client process can use the same call ID to
retrieve the original result. A client timeout does not cancel the job. Use a
new call ID only when you want a new run.

## 6. Stop the services

Press Ctrl-C in terminal B, then in terminal A. Keep `.state/agent-walkthrough/`
if you want to restart the services and retry the same call later.

If the run stays queued, check terminal A. If the workflow stays pending, check
terminal B and confirm that both terminals sourced the same environment file.
The [local troubleshooting guide](local-development.md#if-a-job-does-not-advance)
covers other startup and recovery problems.

Next: try [launch-only mode](use-cases.md#agent-tool-call) to return a run ID
without waiting, or run the [SQL and Substrait pipeline](use-cases.md#sql-and-substrait-pipeline)
without starting services.
