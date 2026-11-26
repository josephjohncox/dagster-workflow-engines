"""Settling a reservation and sending a reserved request.

``Bindings.reserve`` calls ``settle_reservation`` on the row it read back after
its insert-or-ignore, and ``Coordinator._deliver`` runs ``deliver`` over an
adapter that implements ``DeliveryPort``. Nagini verifies this exact file; see
``docs/verification.md``.

``stage`` is a real field of the adapter: 0 reserved and not recorded as sent when
the adapter was built, 1 the engine call returned, 2 recorded locally as sent
(already so when the adapter was built, or after ``record``). The port contracts
are what the adapter promises and it checks them at runtime. What is proved is
the order ``deliver`` uses them in: no engine call for an already recorded
reservation, and the local record only after an engine call returned. Stage 2 is
a local observation; stage 0 does not mean the engine never accepted the request,
because a lost response can leave an accepted execution unrecorded. That the
engine rejects ID reuse, and that the insert and read-back are one transaction,
are assumptions about the adapters and the database.
"""

from workflow_ipc.proof_annotations import (
    Acc,
    ContractOnly,
    Ensures,
    Exsures,
    Implies,
    Requires,
    Result,
    ResultT,
)


class DigestMismatch(Exception):
    """The key is already reserved for a different request."""


def settle_reservation(stored_id: str, stored_digest: str, derived_id: str, digest: str) -> str:
    """The execution ID for a key whose row was read back, or a mismatch.

    ``derived_id`` is what a new row would have received. A reattachment returns
    the ID that was stored first, and a different digest is never accepted.
    """
    Ensures(ResultT(str) == stored_id)
    Ensures(stored_digest == digest)
    Exsures(DigestMismatch, stored_digest != digest)
    if stored_digest != digest:
        raise DigestMismatch()
    return stored_id


class DeliveryPort:
    """One reservation being sent; adapters override every method."""

    def __init__(self) -> None:
        self.stage = 0  # type: int

    @ContractOnly
    def recorded(self) -> bool:
        Requires(Acc(self.stage))
        Requires(self.stage == 0 or self.stage == 2)
        Ensures(Acc(self.stage))
        Ensures(Implies(Result(), self.stage == 2))
        Ensures(Implies(not Result(), self.stage == 0))
        return False

    @ContractOnly
    def send(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 0)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 1)
        Exsures(Exception, Acc(self.stage) and self.stage == 0)

    @ContractOnly
    def record(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 1)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 2)
        Exsures(Exception, Acc(self.stage) and self.stage == 1)


def deliver(port: DeliveryPort) -> None:
    """Send a reserved request unless it is recorded as sent, then record it."""
    Requires(Acc(port.stage))
    Requires(port.stage == 0 or port.stage == 2)
    Ensures(Acc(port.stage))
    Ensures(port.stage == 2)
    Exsures(Exception, Acc(port.stage) and (port.stage == 0 or port.stage == 1))
    if not port.recorded():
        port.send()
        port.record()
