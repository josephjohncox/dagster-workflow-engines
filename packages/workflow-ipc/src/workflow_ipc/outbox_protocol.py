"""The outbox dispatch sequence and the receipt gate in front of its acknowledgement.

``mailbox.dispatch_one`` runs ``dispatch`` over an adapter that implements
``OutboxPort`` with the real mailbox, send function and ``require_durable``.
Nagini verifies this exact file; see ``docs/verification.md``.

``stage`` is a real field of the adapter, not a model: 0 nothing claimed,
1 claimed, 2 receipt obtained, 3 receipt accepted as durable for this message,
4 acknowledged, 5 released for redelivery, 6 release itself failed. The port contracts are what the
adapter promises, and the adapter checks them at runtime. What is proved is that
``dispatch`` calls ``ack`` only after ``confirm`` returned, never after an
exception, and releases a claimed item before a failure of ``send`` or
``confirm`` leaves, unless releasing itself fails. That the
lease update is conditional on the token and deadline is the SQL in
``Mailbox._finish``, tested but not proved here.
"""

from workflow_ipc.proof_annotations import (
    Acc,
    ContractOnly,
    Ensures,
    Exsures,
    Implies,
    Requires,
    Result,
)


def receipt_acceptable(is_receipt: bool, same_message: bool, durable_is_true: bool) -> bool:
    """Whether a send result may be treated as a durable receipt for this message."""
    Ensures(Implies(Result(), is_receipt))
    Ensures(Implies(Result(), same_message))
    Ensures(Implies(Result(), durable_is_true))
    Ensures(Implies(is_receipt and same_message and durable_is_true, Result()))
    if not is_receipt or not same_message:
        return False
    return durable_is_true


class OutboxPort:
    """One outbox item moving through ``dispatch``; adapters override every method."""

    def __init__(self) -> None:
        self.stage = 0  # type: int

    @ContractOnly
    def claim(self) -> bool:
        Requires(Acc(self.stage))
        Requires(self.stage == 0)
        Ensures(Acc(self.stage))
        Ensures(Implies(Result(), self.stage == 1))
        Ensures(Implies(not Result(), self.stage == 0))
        Exsures(Exception, Acc(self.stage) and self.stage == 0)
        return False

    @ContractOnly
    def send(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 1)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 2)
        Exsures(Exception, Acc(self.stage) and self.stage == 1)

    @ContractOnly
    def confirm(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 2)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 3)
        Exsures(Exception, Acc(self.stage) and self.stage == 2)

    @ContractOnly
    def ack(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 3)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 4)
        Exsures(Exception, Acc(self.stage) and self.stage == 3)

    @ContractOnly
    def retry(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 1 or self.stage == 2 or self.stage == 3)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 5)
        Exsures(Exception, Acc(self.stage) and self.stage == 6)


def dispatch(port: OutboxPort) -> bool:
    """Claim, send, require a durable receipt, then acknowledge; release on failure."""
    Requires(Acc(port.stage))
    Requires(port.stage == 0)
    Ensures(Acc(port.stage))
    Ensures(Implies(Result(), port.stage == 4))
    Ensures(Implies(not Result(), port.stage == 0))
    Exsures(
        Exception,
        Acc(port.stage)
        and (port.stage == 0 or port.stage == 3 or port.stage == 5 or port.stage == 6),
    )
    if not port.claim():
        return False
    try:
        port.send()
        port.confirm()
    except Exception as error:
        port.retry()
        raise error
    port.ack()
    return True
