"""Runtime no-op counterparts of the Nagini contract functions used in proofs.

``retirement_policy`` marks its specification with ``Ensures``/``Implies``/
``Result``. Nagini recognises a contract call by the name of the called
function, so the verifier reads those specifications from the shipped source.
At runtime the same calls must be inert and must not need the verifier or its
Java and Z3 stack, so they resolve here.

Only names that exist upstream in ``nagini_contracts.contracts`` belong in this
file; ``scripts/check_proof_seam.py`` compares them with the pinned release.
``Result`` returns ``True`` because the annotated functions return ``bool``.
The values returned here are never a basis for a decision: every call appears
in an ``Ensures`` expression that only the verifier interprets.
"""


def Requires(expr: bool) -> bool:
    return True


def Ensures(expr: bool) -> bool:
    return True


def Implies(p: bool, q: bool) -> bool:
    return True


def Result() -> bool:
    return True
