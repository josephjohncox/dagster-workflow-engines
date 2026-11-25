"""The decision to retire an artifact file, given facts already observed.

``retention._classify_files`` calls these two functions for every managed
published name and every ``.pending-`` name it scans, under the locks it already
holds. Nagini verifies this exact file; see ``docs/verification.md``.

What is proved is only the decision over its inputs: a name may be retired only
if every guard below holds, and is retired whenever they all hold. That the
inputs describe the current database and directory, that a stat and clock were
read correctly, and that the later unlink is safe are outside this function.
The final recheck before an unlink (``retention._digest_still_live``) is a
different predicate that also looks at digest and filename lease aliases.
"""

from workflow_ipc.proof_annotations import Ensures, Implies, Result


def published_retirable(
    managed: bool,
    pinned: bool,
    referenced: bool,
    active_lease: bool,
    horizon_enabled: bool,
    aged: bool,
    blocked: bool,
) -> bool:
    """Whether a published artifact name may be retired.

    ``managed``: the digest has a recorded published row. ``pinned``: a pin
    exists. ``referenced``: a digest appears in a protected reference.
    ``active_lease``: the name has a live lease. ``horizon_enabled``: an orphan
    age horizon is configured. ``aged``: the file is at least that old.
    ``blocked``: a legacy input blocks all deletion.
    """
    Ensures(Implies(Result(), managed))
    Ensures(Implies(Result(), not pinned))
    Ensures(Implies(Result(), not referenced))
    Ensures(Implies(Result(), not active_lease))
    Ensures(Implies(Result(), horizon_enabled))
    Ensures(Implies(Result(), aged))
    Ensures(Implies(Result(), not blocked))
    Ensures(
        Implies(
            managed
            and not pinned
            and not referenced
            and not active_lease
            and horizon_enabled
            and aged
            and not blocked,
            Result(),
        )
    )
    if not managed or pinned or referenced or active_lease or not horizon_enabled or blocked:
        return False
    return aged


def pending_retirable(
    active_lease: bool,
    expired_lease: bool,
    horizon_enabled: bool,
    aged: bool,
    blocked: bool,
) -> bool:
    """Whether a ``.pending-`` name may be retired.

    ``expired_lease``: a recorded, not yet retired lease for the name was
    released or has passed its deadline. The other arguments are as above, with
    the pending age horizon.
    """
    Ensures(Implies(Result(), not active_lease))
    Ensures(Implies(Result(), expired_lease))
    Ensures(Implies(Result(), horizon_enabled))
    Ensures(Implies(Result(), aged))
    Ensures(Implies(Result(), not blocked))
    Ensures(
        Implies(
            not active_lease and expired_lease and horizon_enabled and aged and not blocked,
            Result(),
        )
    )
    if active_lease or blocked or not horizon_enabled:
        return False
    return expired_lease and aged
