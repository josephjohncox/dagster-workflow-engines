"""Synthetic support answers and a deterministic scorer for the use cases."""

from dataclasses import dataclass


@dataclass(frozen=True)
class EvaluationCase:
    answer: str
    required_phrase: str


CASES = {
    "shipping": EvaluationCase("Standard delivery takes two days.", "two days"),
    "refund": EvaluationCase("Ask for a refund within thirty days.", "thirty days"),
    "support": EvaluationCase("Send support a letter.", "email support"),
}


def passes(case_id: str) -> bool:
    """Check for a required phrase. Replace this stub with your evaluation policy."""
    case = CASES[case_id]
    return case.required_phrase.casefold() in case.answer.casefold()
