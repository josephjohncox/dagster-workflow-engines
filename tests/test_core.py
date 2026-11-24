from concurrent.futures import ThreadPoolExecutor
from threading import Lock

import pytest
from dagster_workflow_engines.core import Bindings, Coordinator, Status, Submission
from workflow_ipc.database import Database
from workflow_ipc.messages import ConflictError


class MemoryEngine:
    """Contract fake, not evidence of backend durability."""

    identity = "test:deployment"

    def __init__(self):
        self.executions = {}
        self.lock = Lock()
        self.lose_response = False

    def submit(self, execution_id, submission):
        assert submission.workflow
        with self.lock:
            self.executions.setdefault(execution_id, Status.RUNNING)
        if self.lose_response:
            self.lose_response = False
            raise ConnectionError("Accepted but response lost")

    def status(self, execution_id):
        return self.executions[execution_id]

    def result(self, execution_id):
        return self.executions[execution_id]

    def cancel(self, execution_id):
        self.executions[execution_id] = Status.CANCELED

    def close(self):
        return None


def test_concurrent_idempotency_and_reconciliation(tmp_path):
    db = Database(f"sqlite:///{tmp_path}/bindings.db")
    engine = MemoryEngine()
    coordinator = Coordinator(engine, Bindings(db))
    submission = Submission("work", {"n": 1})
    engine.lose_response = True
    with pytest.raises(ConnectionError):
        coordinator.submit("key", submission)
    with ThreadPoolExecutor(max_workers=8) as pool:
        executions = list(pool.map(lambda _: coordinator.submit("key", submission), range(20)))
    assert len(engine.executions) == 1
    assert len(set(executions)) == 1
    with pytest.raises(ConflictError):
        coordinator.submit("key", Submission("work", {"n": 2}))
    engine.executions[executions[0].execution_id] = Status.SUCCEEDED
    reopened = Coordinator(engine, Bindings(Database(db.url)))
    assert reopened.reconcile() == {"key": Status.SUCCEEDED}
    assert len(engine.executions) == 1
    assert reopened.reconcile() == {}
