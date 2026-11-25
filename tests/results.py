"""Decode the dictionary results that this repository's own workflows return."""


def result_object(value: object) -> dict[str, object]:
    """``Coordinator.wait`` yields an arbitrary engine value; these tests return dicts."""
    assert isinstance(value, dict), f"expected a dict result, got {type(value).__name__}"
    return value
