"""Runtime no-op counterparts of the Nagini contract functions used in proofs.

The ``*_policy`` and ``*_protocol`` modules mark their specifications with
``Requires``/``Ensures``/``Exsures``/``Acc``/``Old``/``Result`` calls. Nagini
recognises a contract call by the name of the called function, so the verifier
reads those specifications from the shipped source. At runtime the same calls
must be inert and must not need the verifier or its Java and Z3 stack, so they
resolve here.

Only names that exist upstream in ``nagini_contracts.contracts`` belong in this
file; ``scripts/verify_proofs.py`` compares them with the pinned release.
``Result`` returns ``True`` because the annotated functions return ``bool``, and
``ResultT`` returns a default value of the requested type. Those values are never
a basis for a decision: every call appears in a contract expression that only
the verifier interprets, and the contracts of an abstract port are never run
because adapters override the port methods.
"""

from typing import TypeVar

T = TypeVar("T")


def Requires(expr: bool) -> bool:
    return True


def Ensures(expr: bool) -> bool:
    return True


def Exsures(exception: type, expr: bool) -> bool:
    return True


def Implies(p: bool, q: bool) -> bool:
    return True


def Result() -> bool:
    return True


def ResultT(t: type) -> str:
    return ""


def Old(expr: T) -> T:  # noqa: UP047 - Nagini's mypy 1.5 cannot read PEP 695 syntax
    return expr


def Acc(field: object, ratio: int = 1) -> bool:
    return True


def ContractOnly(func: T) -> T:  # noqa: UP047 - Nagini's mypy 1.5 cannot read PEP 695 syntax
    return func
