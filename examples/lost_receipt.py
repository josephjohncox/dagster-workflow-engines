"""Drop a durable receipt after commit, reopen Flight, and retry the same envelope."""

import argparse
import json
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from workflow_ipc.artifacts import ArtifactRef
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


def report_notice(report: object) -> Envelope:
    """Turn a saved gate result into a notice that points to the committed report."""
    if not isinstance(report, dict):
        raise ValueError("Use a JSON result from a completed release check")
    release_key = report.get("release_key")
    run_id = report.get("dagster_run_id")
    summary = report.get("summary")
    reference = report.get("report_artifact")
    if not isinstance(release_key, str) or not release_key:
        raise ValueError("The result needs a release key")
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("The result needs a Dagster run ID")
    if not isinstance(summary, dict) or summary.get("decision") not in ("PASS", "HOLD"):
        raise ValueError("The result needs a PASS or HOLD decision")
    if not isinstance(reference, dict):
        raise ValueError("The result needs a report artifact from a completed check")
    artifact = ArtifactRef.from_dict(reference)
    return Envelope.json(
        "evaluation.completed.v1",
        release_key,
        {
            "release_key": release_key,
            "dagster_run_id": run_id,
            "decision": summary["decision"],
            "report_artifact": artifact.to_dict(),
        },
        message_id=f"{run_id}/report",
        correlation_id=run_id,
    )


def demonstrate(state: Path, message: Envelope | None = None) -> dict[str, object]:
    sender_url = f"sqlite:///{state.resolve() / 'sender.db'}"
    receiver_url = f"sqlite:///{state.resolve() / 'receiver.db'}"
    outbox = Mailbox(Database(sender_url), "report-outbox")
    inbox = Mailbox(Database(receiver_url), "report-inbox")
    if message is None:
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, help="Send a JSON result saved by the release check")
    args = parser.parse_args()
    message = None
    if args.report is not None:
        try:
            message = report_notice(json.loads(args.report.read_text(encoding="utf-8")))
        except (OSError, TypeError, ValueError) as error:
            parser.error(f"{args.report}: {error}")
    with TemporaryDirectory(prefix="flight-lost-receipt-") as state:
        print(json.dumps(demonstrate(Path(state), message), sort_keys=True))


if __name__ == "__main__":
    main()
