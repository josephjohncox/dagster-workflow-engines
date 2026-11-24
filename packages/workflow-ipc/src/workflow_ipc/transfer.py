"""Streaming Flight transfer of content-addressed Arrow artifacts."""

import re

import pyarrow.flight as flight

from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.security import (
    FlightClientSecurity,
    FlightServerSecurity,
    SecuredFlightServer,
    connect_flight,
)


def _digest(value: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError("Expected a SHA-256 artifact ticket")
    return value


class ArtifactServer(SecuredFlightServer):
    def __init__(
        self,
        store: LocalArtifactStore,
        location: str = "grpc://127.0.0.1:0",
        *,
        security: FlightServerSecurity | None = None,
    ):
        super().__init__(location, security=security)
        self.store = store

    def do_put(self, context, _descriptor, reader, writer):
        self._authorize(context)
        result = self.store.write_batches(
            reader.schema, (chunk.data for chunk in reader if chunk.data is not None)
        )
        # Receipt follows file and directory fsync, never an incomplete upload.
        writer.write(result.sha256.encode())

    def do_get(self, context, ticket):
        self._authorize(context)
        digest = _digest(ticket.ticket.decode())
        reference = ArtifactRef((self.store.root / f"{digest}.arrow").as_uri(), digest)
        return flight.RecordBatchStream(self.store.read_table(reference))

    def list_actions(self, context):
        self.reject_unsupported(context)

    def do_action(self, context, _action):
        self.reject_unsupported(context)


class ArtifactClient:
    def __init__(
        self,
        location: str,
        *,
        timeout: float = 60,
        security: FlightClientSecurity | None = None,
    ):
        self.location = location.rstrip("/")
        self.client = connect_flight(location, security)
        self.options = flight.FlightCallOptions(timeout=timeout)

    def put(self, table) -> ArtifactRef:
        writer, metadata = self.client.do_put(
            flight.FlightDescriptor.for_command(b"workflow.artifact.v1"),
            table.schema,
            options=self.options,
        )
        try:
            writer.write_table(table)
            writer.done_writing()
            receipt = metadata.read()
            if receipt is None:
                raise RuntimeError("Missing committed artifact receipt")
            digest = _digest(receipt.to_pybytes().decode())
        finally:
            writer.close()
        return ArtifactRef(f"{self.location}/{digest}", digest)

    def get(self, reference: ArtifactRef, store: LocalArtifactStore) -> ArtifactRef:
        if reference.uri != f"{self.location}/{reference.sha256}" or reference.format != "arrow":
            raise ValueError("Reference belongs to a different Flight endpoint")
        reader = self.client.do_get(
            flight.Ticket(_digest(reference.sha256).encode()), options=self.options
        )
        result = store.write_batches(
            reader.schema, (chunk.data for chunk in reader if chunk.data is not None)
        )
        if result.sha256 != reference.sha256:
            raise ValueError("Downloaded artifact checksum mismatch")
        return result

    def close(self):
        self.client.close()
