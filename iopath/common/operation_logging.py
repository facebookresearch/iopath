# Copyright (c) Meta Platforms, Inc. and affiliates. All Rights Reserved.

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Literal

IOEvent = Literal["diagnostic", "io_event"]
_sink: ContextVar[Callable[[IOEvent], None] | None] = ContextVar(
    "iopath_operation_logging", default=None
)


@contextmanager
def sanitized_operation_logging(sink: Callable[[IOEvent], None]) -> Iterator[None]:
    """Replace I/O diagnostics with fixed events for this execution context.

    Keep the scope active through stream close. Executor users must propagate
    the context (for example with asyncio.to_thread). Other callers retain their
    logging and sampling state. Sink failures never change an I/O result.
    """
    token = _sink.set(sink)
    try:
        yield
    finally:
        _sink.reset(token)


def sanitized_logging_active() -> bool:
    return _sink.get() is not None


def emit_sanitized_event(event: IOEvent) -> None:
    sink = _sink.get()
    if sink is not None:
        try:
            sink(event)
        except Exception:
            pass


class OperationLogger(logging.LoggerAdapter):
    def __init__(self, name: str) -> None:
        super().__init__(logging.getLogger(name), {})

    def log(self, level: int, msg: object, *args: object, **kwargs: Any) -> None:
        if sanitized_logging_active():
            emit_sanitized_event("diagnostic")
        else:
            stacklevel = kwargs.pop("stacklevel", 1)
            self.logger.log(level, msg, *args, stacklevel=stacklevel + 1, **kwargs)
