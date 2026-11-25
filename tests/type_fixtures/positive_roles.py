"""Control fixture: correctly typed use of each checked role must pass ty."""

from dagster_workflow_engines.core import Execution, Reservation
from dagster_workflow_engines.identity import engine_identity, execution_id, submission_key
from dagster_workflow_engines.submission import Submission
from workflow_ipc.mailbox import Delivery, Mailbox
from workflow_ipc.receipts import DurableReceipt, Receipt, require_durable


def use(mailbox: Mailbox, delivery: Delivery, receipt: Receipt) -> Execution:
    mailbox._ack_after_durable_receipt(delivery, require_durable(receipt, "m"))
    durable: DurableReceipt = DurableReceipt("m")
    assert durable
    execution = Execution(engine_identity("e"), submission_key("k"), execution_id("x"))
    reservation = Reservation(execution, Submission("workflow", {"n": 1}))
    return reservation.execution
