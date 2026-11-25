"""Distinct names for the string identities of a durable submission.

``NewType`` separates these roles for static checking only. It does not
authenticate a value taken from a database or SDK, and it does not prove that an
identity is fresh or unused. Values from those sources are parsed through the
constructors below before they reach checked code.
"""

from typing import NewType

from workflow_ipc.messages import fingerprint

EngineIdentity = NewType("EngineIdentity", str)
SubmissionKey = NewType("SubmissionKey", str)
ExecutionId = NewType("ExecutionId", str)
RequestDigest = NewType("RequestDigest", str)


def _text(role: str, value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"A nonempty {role} string is required")
    return value


def engine_identity(value: object) -> EngineIdentity:
    return EngineIdentity(_text("engine identity", value))


def submission_key(value: object) -> SubmissionKey:
    return SubmissionKey(_text("caller submission key", value))


def execution_id(value: object) -> ExecutionId:
    return ExecutionId(_text("execution ID", value))


def request_digest(value: object) -> RequestDigest:
    return RequestDigest(_text("request digest", value))


def execution_id_for(engine: EngineIdentity, key: SubmissionKey) -> ExecutionId:
    """The deterministic ID a new binding for ``(engine, key)`` is stored under."""
    return ExecutionId("dw-" + fingerprint([engine, key]))
