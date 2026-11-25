"""Delivery receipts and the check that gates an outbox acknowledgement.

``Receipt`` is the public two-field acknowledgement. ``DurableReceipt`` can only
be obtained from ``require_durable`` and means that, for one message, a receipt
with ``durable`` exactly ``True`` and the same message ID was seen. It does not
prove that the receiver committed anything to disk: that trusts the
authenticated receiver, and a ``DurableReceipt`` is not a security boundary
against code in the same process.
"""

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Receipt:
    message_id: str
    durable: bool


@dataclass(frozen=True)
class DurableReceipt:
    """A receipt that passed ``require_durable`` for ``message_id``."""

    message_id: str


def decode_receipt(body: bytes) -> Receipt:
    """Decode the v1 two-field JSON receipt exactly, rejecting any other shape."""
    try:
        value = json.loads(body)
    except ValueError as exc:
        raise RuntimeError("Malformed delivery receipt") from exc
    if (
        not isinstance(value, dict)
        or value.keys() != {"message_id", "durable"}
        or not isinstance(value["message_id"], str)
        or type(value["durable"]) is not bool
    ):
        raise RuntimeError("Malformed delivery receipt")
    return Receipt(value["message_id"], value["durable"])


def require_durable(receipt: object, message_id: str) -> DurableReceipt:
    """Accept only a ``Receipt`` for ``message_id`` whose ``durable`` is exactly ``True``."""
    if not isinstance(receipt, Receipt):
        raise TypeError("A send must return a Receipt")
    if receipt.message_id != message_id:
        raise ValueError("Receipt identity mismatch")
    if receipt.durable is not True:
        raise ValueError("An outbox requires a durable receiver receipt")
    return DurableReceipt(message_id)
