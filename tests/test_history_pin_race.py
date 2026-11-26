"""A concurrent loser that returns the winner's checkpoint still pins it for its own history."""

import threading

import pytest
from datafusion_workflows.runner import DataFusionRunner, Query
from workflow_ipc.artifacts import ArtifactRef, LocalArtifactStore
from workflow_ipc.faults import clear_fault_hooks, install_fault_hook
from workflow_ipc.publications import history_holder

from tests.durable_database import durable_db

assert durable_db

QUERY = Query.sql("select cast(7 as bigint) as answer")


@pytest.fixture(autouse=True)
def no_fault_hooks():
    clear_fault_hooks()
    yield
    clear_fault_hooks()


def pins(database, digest: str) -> set[str]:
    with database.transaction() as tx:
        rows = tx.execute("SELECT holder FROM artifact_pins WHERE digest=?", (digest,)).fetchall()
    return {str(row[0]) for row in rows}


def race(database, tmp_path, *, winner_kwargs, loser_kwargs) -> tuple[ArtifactRef, ArtifactRef]:
    """The loser reserves first, then waits while the winner completes the stage."""
    root = tmp_path / "artifacts"
    loser_runner = DataFusionRunner(database, LocalArtifactStore(root, database))
    winner_runner = DataFusionRunner(database, LocalArtifactStore(root, database))
    winner_done = threading.Event()
    loser_waiting = threading.Event()
    outcome: dict[str, ArtifactRef | BaseException] = {}

    def hook(_name):
        if threading.current_thread().name == "loser":
            loser_waiting.set()
            assert winner_done.wait(30)

    install_fault_hook("before_stage_compute", hook)

    def run_loser():
        try:
            outcome["loser"] = loser_runner.run("stage", QUERY, **loser_kwargs)
        except BaseException as exc:
            outcome["loser_error"] = exc

    thread = threading.Thread(target=run_loser, name="loser")
    thread.start()
    assert loser_waiting.wait(30)
    outcome["winner"] = winner_runner.run("stage", QUERY, **winner_kwargs)
    winner_done.set()
    thread.join(60)
    assert not thread.is_alive()
    assert "loser_error" not in outcome, outcome.get("loser_error")
    winner, loser = outcome["winner"], outcome["loser"]
    assert isinstance(winner, ArtifactRef) and isinstance(loser, ArtifactRef)
    return winner, loser


def test_loser_pins_the_returned_winner_when_the_winner_kept_no_history(durable_db, tmp_path):
    winner, loser = race(
        durable_db,
        tmp_path,
        winner_kwargs={},
        loser_kwargs={"retain_history": True, "history_scope": "loser-engine"},
    )
    assert loser == winner
    digest = winner.sha256
    assert history_holder("stage", "loser-engine") in pins(durable_db, digest)


def test_both_scopes_are_pinned_when_both_retain_history(durable_db, tmp_path):
    winner, loser = race(
        durable_db,
        tmp_path,
        winner_kwargs={"retain_history": True, "history_scope": "winner-engine"},
        loser_kwargs={"retain_history": True, "history_scope": "loser-engine"},
    )
    assert loser == winner
    digest = winner.sha256
    held = pins(durable_db, digest)
    assert {
        history_holder("stage", "winner-engine"),
        history_holder("stage", "loser-engine"),
        "checkpoint:stage",
    } <= held


def test_a_loser_without_history_adds_no_history_pin(durable_db, tmp_path):
    winner, loser = race(
        durable_db,
        tmp_path,
        winner_kwargs={"retain_history": True, "history_scope": "winner-engine"},
        loser_kwargs={},
    )
    assert loser == winner
    digest = winner.sha256
    assert pins(durable_db, digest) == {
        history_holder("stage", "winner-engine"),
        "checkpoint:stage",
    } | {holder for holder in pins(durable_db, digest) if holder.startswith("publication:")}
