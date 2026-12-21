"""Register synchronous handlers before starting a worker."""

from collections.abc import Callable
from inspect import iscoroutinefunction
from typing import Any, TypeVar

from .enqueue import enqueue

__all__ = ["dispatch", "enqueue", "job"]

Handler = Callable[..., Any]
F = TypeVar("F", bound=Handler)
_handlers: dict[str, Handler] = {}


def job(name: str) -> Callable[[F], F]:
    def register(handler: F) -> F:
        if not name or name in _handlers:
            raise ValueError(f"Empty or duplicate job name: {name!r}")
        if iscoroutinefunction(handler):
            raise TypeError("Job handlers must be synchronous")
        _handlers[name] = handler
        return handler

    return register


def dispatch(name: str, payload: dict[str, Any]) -> None:
    _handlers[name](**payload)

