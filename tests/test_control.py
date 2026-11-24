from dataclasses import asdict, replace

import pytest
from dagster_workflow_engines.core import Bindings, Coordinator
from dagster_workflow_engines.messages import ControlHandler, process_one
from workflow_ipc.database import Database
from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import ConflictError, Envelope

from tests.test_core import MemoryEngine


def test_arrow_control_submission_and_reply_replay(tmp_path):
    db = Database(f"sqlite:///{tmp_path}/control.db")
    engine = MemoryEngine()
    handler = ControlHandler(Coordinator(engine, Bindings(db)), db)
    inbox, replies = Mailbox(db, "inbox"), Mailbox(db, "replies")
    message = Envelope.json(
        "workflow.submit.v1",
        "caller",
        {
            "workflow": "work",
            "payload": {"n": 1},
            "queue": "test",
        },
    )
    inbox.put(message)
    assert process_one(inbox, handler, replies)
    assert not process_one(inbox, handler, replies)
    response = replies.claim()
    assert response is not None
    assert response.message == handler(message)
    assert len(engine.executions) == 1
    with pytest.raises(ConflictError):
        handler(replace(message, payload=b"{}"))
    execution = response.message.json_value()
    cancel = Envelope.json("workflow.cancel.v1", "cancel", execution)
    assert handler(cancel).json_value()["cancel_requested"]
    assert handler(cancel) == handler(cancel)
    assert asdict(response.message)["causation_id"] == message.message_id
    # A reused message ID cannot launch a different logical submission, even
    # when the caller tries to change the submission key as well.
    with pytest.raises(ConflictError):
        handler(replace(message, submission_key="another-key"))
    assert len(engine.executions) == 1
