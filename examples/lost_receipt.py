"""Drop a durable receipt after commit, reopen Flight, and retry the same envelope."""

import json
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from workflow_ipc.database import Database
from workflow_ipc.flight import MessageClient, MessageServer, Receipt
from workflow_ipc.mailbox import Mailbox, dispatch_one
from workflow_ipc.messages import Envelope


class ReceiptLost(ConnectionError):
    """The demo discards the response before the dispatcher can acknowledge it."""


@contextmanager
def connect_inbox(inbox: Mailbox) -> Generator[MessageClient]:
    with ExitStack() as closing:
        server = MessageServer(inbox=inbox)
        closing.callback(server.shutdown)
        client = MessageClient(f"grpc://127.0.0.1:{server.port}")
        closing.callback(client.close)
        yield client


def demonstrate(state: Path) -> dict[str, object]:
    sender_url = f"sqlite:///{state.resolve() / 'sender.db'}"
    receiver_url = f"sqlite:///{state.resolve() / 'receiver.db'}"
    outbox = Mailbox(Database(sender_url), "report-outbox")
    inbox = Mailbox(Database(receiver_url), "report-inbox")
    message = Envelope.json(
        "evaluation.completed.v1",
        "release-42",
        {"decision": "HOLD", "regressions": 1},
        message_id="release-42/report",
    )
    outbox.put(message)

    with connect_inbox(inbox) as client:

        def drop_receipt(item: Envelope) -> Receipt:
            receipt = client.send(item)
            if not receipt.durable:
                raise RuntimeError("This example requires a durable inbox")
            raise ReceiptLost("Discard the receipt after the remote inbox commits")

        try:
            dispatch_one(outbox, drop_receipt)
        except ReceiptLost:
            pass
        else:
            raise RuntimeError("The receipt loss was not exercised")

    # Open the same files with new mailbox objects and a new Flight server and client.
    outbox = Mailbox(Database(sender_url), "report-outbox")
    inbox = Mailbox(Database(receiver_url), "report-inbox")
    with connect_inbox(inbox) as client:
        if not dispatch_one(outbox, client.send):
            raise RuntimeError("The sender lost the unacknowledged message")

    delivery = inbox.claim()
    if delivery is None or delivery.message != message or delivery.attempts != 1:
        raise RuntimeError("The receiver did not preserve the original message")
    inbox.ack(delivery)
    if inbox.claim() is not None or outbox.claim() is not None:
        raise RuntimeError("A completed delivery is still pending")
    return {
        "message_id": message.message_id,
        "flight_sends": 2,
        "receiver_deliveries": 1,
        "sender_pending": False,
        "payload": delivery.message.json_value(),
    }


def main() -> None:
    with TemporaryDirectory(prefix="flight-lost-receipt-") as state:
        print(json.dumps(demonstrate(Path(state)), sort_keys=True))


if __name__ == "__main__":
    main()
