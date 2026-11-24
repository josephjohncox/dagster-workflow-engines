"""Versioned Arrow IPC envelopes. No Python pickle crosses this interface."""

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pyarrow as pa

VERSION = 1
SCHEMA = pa.schema(
    [
        pa.field("version", pa.uint16(), nullable=False),
        pa.field("message_id", pa.string(), nullable=False),
        pa.field("kind", pa.string(), nullable=False),
        pa.field("submission_key", pa.string(), nullable=False),
        pa.field("correlation_id", pa.string(), nullable=False),
        pa.field("causation_id", pa.string(), nullable=False),
        pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("content_type", pa.string(), nullable=False),
        pa.field("payload", pa.binary(), nullable=False),
    ],
    metadata={b"workflow-ipc": b"1"},
)


class ConflictError(ValueError):
    """An immutable identity was reused with different content."""


def canonical_json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def fingerprint(value: Any) -> str:
    return hashlib.sha256(canonical_json(value)).hexdigest()


@dataclass(frozen=True)
class Envelope:
    message_id: str
    kind: str
    submission_key: str
    payload: bytes
    created_at: datetime
    correlation_id: str = ""
    causation_id: str = ""
    content_type: str = "application/json"
    version: int = VERSION

    def __post_init__(self) -> None:
        if self.version != VERSION:
            raise ValueError(f"Unsupported message version: {self.version}")
        if not all((self.message_id, self.kind, self.submission_key, self.content_type)):
            raise ValueError(
                "Message identity, kind, submission key, and content type are required"
            )
        if self.created_at.tzinfo is None or self.created_at.utcoffset() is None:
            raise ValueError("created_at must be timezone-aware")
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")

    @classmethod
    def json(cls, kind: str, submission_key: str, value: Any, **kwargs: Any) -> "Envelope":
        return cls(
            message_id=kwargs.pop("message_id", str(uuid4())),
            kind=kind,
            submission_key=submission_key,
            payload=canonical_json(value),
            created_at=kwargs.pop("created_at", datetime.now(UTC)),
            **kwargs,
        )

    def json_value(self) -> Any:
        if self.content_type != "application/json":
            raise ValueError("Envelope is not JSON")
        return json.loads(self.payload)


def encode(message: Envelope) -> bytes:
    row = {name: getattr(message, name) for name in SCHEMA.names}
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, SCHEMA) as writer:
        writer.write_table(pa.Table.from_pylist([row], schema=SCHEMA))
    return sink.getvalue().to_pybytes()


def decode(data: bytes, *, max_bytes: int = 16 * 1024 * 1024) -> Envelope:
    if len(data) > max_bytes:
        raise ValueError("Envelope exceeds the configured wire size limit")
    source = pa.BufferReader(data)
    with pa.ipc.open_stream(source) as reader:
        if not reader.schema.equals(SCHEMA, check_metadata=True):
            raise ValueError("Unsupported envelope schema")
        table = reader.read_all()
    if table.num_rows != 1 or any(column.null_count for column in table.columns):
        raise ValueError("An envelope must contain exactly one non-null row")
    return Envelope(**table.to_pylist()[0])
