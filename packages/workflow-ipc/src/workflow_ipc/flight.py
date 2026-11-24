"""Flight command delivery with explicit durable and direct receipts."""

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass

import pyarrow.flight as flight

from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import Envelope, canonical_json, decode, encode
from workflow_ipc.security import (
    FlightClientSecurity,
    FlightServerSecurity,
    SecuredFlightServer,
    connect_flight,
)


@dataclass(frozen=True)
class Receipt:
    message_id: str
    durable: bool


class MessageServer(SecuredFlightServer):
    """Bind localhost by default.

    Durable mode acknowledges a committed inbox entry, not completed processing.
    Direct mode invokes a callback and has no replay or crash-recovery guarantee.
    Remote listeners need ``FlightServerSecurity`` with TLS and bearer or mTLS
    authentication, unless ``allow_insecure`` is set.
    """

    def __init__(
        self,
        location: str = "grpc://127.0.0.1:0",
        *,
        inbox: Mailbox | None = None,
        handler: Callable[[Envelope], None] | None = None,
        security: FlightServerSecurity | None = None,
    ):
        if (inbox is None) == (handler is None):
            raise ValueError("Choose exactly one of durable inbox or direct handler")
        super().__init__(location, security=security)
        self.inbox = inbox
        self.handler = handler

    def list_actions(self, context):
        self._authorize(context)
        return [("workflow.send.v1", "Receive one Arrow IPC workflow envelope")]

    def do_action(self, context, action):
        self._authorize(context)
        if action.type != "workflow.send.v1":
            raise flight.FlightServerError(f"Unknown action: {action.type}")
        message = decode(action.body.to_pybytes())
        if self.inbox is not None:
            self.inbox.put(message)
        else:
            assert self.handler is not None
            self.handler(message)
        yield flight.Result(
            canonical_json(asdict(Receipt(message.message_id, self.inbox is not None)))
        )

    def do_get(self, context, _ticket):
        self.reject_unsupported(context)

    def do_put(self, context, _descriptor, _reader, _writer):
        self.reject_unsupported(context)


class MessageClient:
    def __init__(
        self,
        location: str,
        *,
        timeout: float = 30,
        security: FlightClientSecurity | None = None,
    ):
        self.client = connect_flight(location, security)
        self.options = flight.FlightCallOptions(timeout=timeout)

    def send(self, message: Envelope) -> Receipt:
        results = list(
            self.client.do_action(
                flight.Action("workflow.send.v1", encode(message)), options=self.options
            )
        )
        if len(results) != 1:
            raise RuntimeError("Expected exactly one delivery receipt")
        try:
            receipt = Receipt(**json.loads(results[0].body.to_pybytes()))
        except (ValueError, TypeError) as exc:
            raise RuntimeError("Malformed delivery receipt") from exc
        if receipt.message_id != message.message_id:
            raise RuntimeError("Receipt identity mismatch")
        return receipt

    def close(self) -> None:
        self.client.close()
