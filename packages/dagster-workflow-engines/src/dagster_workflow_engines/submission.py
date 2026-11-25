"""Immutable submission requests and their v1 request codec.

A ``Submission`` freezes one actual request when it is constructed. The workflow,
queue and a detached copy of the payload are encoded once as canonical JSON.
That one byte sequence is what is hashed, stored in the binding, and decoded
into fresh dictionaries for every engine send, so later changes to the caller's
dictionaries never alter an already-reserved or already-sent request.

Accepted inputs are the documented portable JSON object domain: a top-level
``dict`` whose nested values are ``None``, ``bool``, ``int``, finite ``float``,
``str``, ``list`` and ``dict`` with ``str`` keys. Tuples, sets, bytes, other
objects, non-finite numbers, non-string keys and cycles are rejected. Nothing is
silently coerced.
"""

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import FrozenInstanceError
from typing import Never

from workflow_ipc.messages import canonical_json

from dagster_workflow_engines.identity import RequestDigest, request_digest

type JsonValue = bool | int | float | str | list[JsonValue] | dict[str, JsonValue] | None

_MAX_DEPTH = 128
_REQUEST_KEYS = frozenset({"workflow", "payload", "queue"})


def _reject(error: type[Exception], where: str, problem: str) -> Never:
    raise error(f"Submission payload at {where}: {problem}")


def _detach(value: object, where: str, depth: int, active: frozenset[int]) -> JsonValue:
    """Return a new tree equal to ``value`` or reject the first nonportable part."""
    if value is None:
        return None
    if type(value) is bool:
        return bool(value)
    if type(value) is int:
        return int(value)
    if type(value) is str:
        return str(value)
    if type(value) is float:
        if not math.isfinite(value):
            _reject(ValueError, where, "numbers must be finite")
        return value
    if depth >= _MAX_DEPTH:
        _reject(ValueError, where, f"nesting is deeper than {_MAX_DEPTH}")
    if isinstance(value, (dict, list)):
        if id(value) in active:
            _reject(ValueError, where, "cycles are not JSON")
        inside = active | {id(value)}
        if isinstance(value, list):
            return [
                _detach(item, f"{where}[{i}]", depth + 1, inside) for i, item in enumerate(value)
            ]
        detached: dict[str, JsonValue] = {}
        for name, item in value.items():
            if type(name) is not str:
                _reject(TypeError, where, f"object keys must be str, not {type(name).__name__}")
            detached[name] = _detach(item, f"{where}.{name}", depth + 1, inside)
        return detached
    _reject(TypeError, where, f"{type(value).__name__} is not a portable JSON value")


def _detach_payload(payload: object) -> dict[str, JsonValue]:
    if not isinstance(payload, dict):
        raise TypeError("Submission payload must be a dict")
    detached = _detach(payload, "$", 0, frozenset())
    if not isinstance(detached, dict):
        raise TypeError("Submission payload must be a dict")
    return detached


def _name(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("workflow and queue are required")
    return value


class Submission:
    """Workflow name, portable JSON payload and queue, frozen at construction.

    ``payload`` returns a new ordinary dictionary on every access.
    """

    __slots__ = ("_request", "queue", "workflow")

    workflow: str
    queue: str
    _request: bytes

    def __init__(
        self, workflow: str, payload: Mapping[str, object], queue: str = "dagster"
    ) -> None:
        detached = _detach_payload(payload)
        workflow, queue = _name(workflow), _name(queue)
        # Sorted-key encoding makes this identical to the v1 request shape that
        # earlier releases persisted for {"workflow", "payload", "queue"}.
        request = canonical_json({"workflow": workflow, "payload": detached, "queue": queue})
        object.__setattr__(self, "workflow", workflow)
        object.__setattr__(self, "queue", queue)
        object.__setattr__(self, "_request", request)

    @property
    def payload(self) -> dict[str, JsonValue]:
        return _detach_payload(json.loads(self._request)["payload"])

    @property
    def canonical_request(self) -> bytes:
        """The immutable v1 request bytes: keys ``payload``, ``queue``, ``workflow``."""
        return self._request

    @property
    def digest(self) -> RequestDigest:
        return request_digest(hashlib.sha256(self._request).hexdigest())

    def to_wire(self) -> dict[str, JsonValue]:
        """A fresh v1 request object: the ``workflow``, ``payload`` and ``queue`` fields."""
        return {"workflow": self.workflow, "payload": self.payload, "queue": self.queue}

    @classmethod
    def from_wire(cls, value: object) -> "Submission":
        """Decode the ``workflow.submit.v1`` JSON object; ``queue`` may be omitted."""
        if not isinstance(value, dict):
            raise TypeError("A submission request must be a JSON object")
        return cls(**value)

    @classmethod
    def from_persisted(cls, body: str) -> "Submission":
        """Decode a stored request without changing the bytes it was stored as.

        A binding written by an earlier release is replayed from its own raw
        body, so its recorded digest still describes what is sent.
        """
        value = json.loads(body)
        if not isinstance(value, dict) or value.keys() != _REQUEST_KEYS:
            raise TypeError("A persisted submission needs exactly workflow, payload and queue")
        submission = cls(**value)
        object.__setattr__(submission, "_request", body.encode())
        return submission

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Submission):
            return NotImplemented
        return self._request == other._request

    def __hash__(self) -> int:
        return hash(self._request)

    def __repr__(self) -> str:
        return (
            f"Submission(workflow={self.workflow!r}, payload={self.payload!r}, "
            f"queue={self.queue!r})"
        )

    def __reduce__(self) -> tuple[type["Submission"], tuple[str, dict[str, JsonValue], str]]:
        return (Submission, (self.workflow, self.payload, self.queue))

    def __setattr__(self, name: str, value: object) -> None:
        raise FrozenInstanceError(f"cannot assign to field {name!r}")

    def __delattr__(self, name: str) -> None:
        raise FrozenInstanceError(f"cannot delete field {name!r}")
