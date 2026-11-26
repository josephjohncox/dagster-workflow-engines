"""The recheck-then-unlink step for one committed retirement.

``retention.finish_retired_artifacts`` runs ``finish_entry`` for each row it
selected as retired with the unlink acknowledgement recorded, inside the root
lock and database transaction it holds. Nagini verifies this exact file; see
``docs/verification.md``.

``stage`` is a real field of the adapter: 0 the committed retirement was
selected under those locks, 1 the recheck found the digest live, 2 the recheck
found it clear, 3 the retirement was reverted to published, 4 the file was
removed. What is proved is that ``finish_entry`` removes bytes only after a
recheck that found the digest clear, and reverts only after one that found it
live. That stage 0 really describes the selected row and held locks is the
caller's obligation and is checked only by tests. That the recheck predicate is
complete, and that the unlink stays within the root, are not proved here.
"""

from workflow_ipc.proof_annotations import (
    Acc,
    ContractOnly,
    Ensures,
    Exsures,
    Implies,
    Requires,
    Result,
)


class RetiredEntryPort:
    """One retired artifact; adapters override every method."""

    def __init__(self) -> None:
        self.stage = 0  # type: int

    @ContractOnly
    def recheck_live(self) -> bool:
        Requires(Acc(self.stage))
        Requires(self.stage == 0)
        Ensures(Acc(self.stage))
        Ensures(Implies(Result(), self.stage == 1))
        Ensures(Implies(not Result(), self.stage == 2))
        Exsures(Exception, Acc(self.stage) and self.stage == 0)
        return False

    @ContractOnly
    def revert(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 1)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 3)
        Exsures(Exception, Acc(self.stage) and self.stage == 1)

    @ContractOnly
    def unlink(self) -> None:
        Requires(Acc(self.stage))
        Requires(self.stage == 2)
        Ensures(Acc(self.stage))
        Ensures(self.stage == 4)
        Exsures(Exception, Acc(self.stage) and self.stage == 2)


def finish_entry(port: RetiredEntryPort) -> None:
    """Recheck, then revert a live digest or remove the bytes of a clear one."""
    Requires(Acc(port.stage))
    Requires(port.stage == 0)
    Ensures(Acc(port.stage))
    Ensures(port.stage == 3 or port.stage == 4)
    Exsures(Exception, Acc(port.stage) and (port.stage == 0 or port.stage == 1 or port.stage == 2))
    if port.recheck_live():
        port.revert()
    else:
        port.unlink()
