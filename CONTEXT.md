# Durable workflow integration

This project connects Dagster runs to durable workflow executions and gives those
executions a shared message and tabular-data vocabulary.

## Language

**Dagster run**:
One execution of a Dagster job, with its own run ID and recorded status.
_Avoid_: Workflow execution when referring specifically to Dagster.

**Durable workflow execution**:
One engine-managed execution whose recorded progress survives worker restarts.
_Avoid_: Dagster run when referring to a Temporal or DBOS execution.

**Workflow delegation**:
A Dagster op or asset invoking an existing durable workflow while Dagster retains
responsibility for its surrounding graph.

**Job pushdown**:
A durable workflow owning the scheduling of a delegated Dagster job's execution
steps.

**Step handoff**:
A Dagster executor assigning an individual execution step to a durable engine
while Dagster retains responsibility for scheduling the graph.

**Execution binding**:
The association between a Dagster run or step and its durable workflow identity.

**Reconciliation**:
The recovery of Dagster's view of an execution from its persisted binding and
the durable engine's recorded state.

**Submission key**:
A caller-provided identity for a logical submission, reused across retries of
that submission.
_Avoid_: Attempt ID.

**Durable receipt**:
Acknowledgement that a workflow message is committed for later processing, not
that its requested work has completed.

**Direct receipt**:
Acknowledgement of a workflow message without a promise to recover it after a
receiver crash.

**Artifact reference**:
The location, format, and content identity of an immutable tabular workflow input
or output.

**Stage checkpoint**:
A committed association between a DataFusion stage submission and its published
output artifact.
