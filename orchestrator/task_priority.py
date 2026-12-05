"""Short-lived manual API waiters; playback still has higher priority."""
from contextlib import contextmanager
from contextvars import ContextVar

manual = ContextVar('manual_media_operation', default=False)


@contextmanager
def operation(enabled=True):
    token = manual.set(bool(enabled))
    try:
        yield
    finally:
        manual.reset(token)
