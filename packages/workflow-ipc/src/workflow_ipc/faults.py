"""Process-local crash seams for tests.

Hooks live only in the process that installs them. Workflow payloads, Flight
messages, and environment variables cannot register or invoke them.
"""

from collections.abc import Callable

_hooks: dict[str, Callable[[str], None]] = {}


def install_fault_hook(name: str, hook: Callable[[str], None]) -> None:
    if not name or hook is None:
        raise ValueError("A fault hook name and callable are required")
    _hooks[name] = hook


def clear_fault_hooks() -> None:
    _hooks.clear()


def fault_point(name: str) -> None:
    hook = _hooks.get(name)
    if hook is not None:
        hook(name)
