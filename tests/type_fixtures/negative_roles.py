"""Each marked line must be rejected by ty with the named rule.

Run only through ``tests/test_type_fixtures.py``; the project's ordinary
``ty check`` excludes this directory.
"""

from dagster_workflow_engines.core import Bindings, Coordinator, Execution
from dagster_workflow_engines.identity import engine_identity, execution_id, submission_key
from dagster_workflow_engines.submission import Submission
from workflow_ipc.mailbox import Delivery, Mailbox
from workflow_ipc.receipts import Receipt


def wrong_identity_role() -> Execution:
    engine, key, ident = engine_identity("e"), submission_key("k"), execution_id("x")
    return Execution(key, engine, ident)  # expect: invalid-argument-type, invalid-argument-type


def raw_request_dict_for_reserve(bindings: Bindings) -> None:
    bindings.reserve("e", "k", {"workflow": "w"})  # expect: invalid-argument-type


def execution_where_reservation_is_required(coordinator: Coordinator, execution: Execution) -> None:
    coordinator._deliver(execution)  # expect: invalid-argument-type


def unvalidated_receipt_for_ack(mailbox: Mailbox, delivery: Delivery, receipt: Receipt) -> None:
    mailbox._ack_after_durable_receipt(delivery, receipt)  # expect: invalid-argument-type


def message_id_for_lease_token(mailbox: Mailbox, delivery: Delivery) -> Delivery:
    return Delivery(delivery.message, "plain string", 1)  # expect: invalid-argument-type


def submission_without_a_workflow_payload_dict() -> Submission:
    return Submission("workflow", ["not", "a", "mapping"])  # expect: invalid-argument-type
