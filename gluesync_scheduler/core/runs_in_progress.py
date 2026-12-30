"""The job runs in progress, so that the shutdown can let them end before it takes Core Hub away.

APScheduler cannot tell: its shutdown cancels the futures of the runs, while their threads go on.
"""

import asyncio
import threading
from contextlib import contextmanager

_lock = threading.Lock()
_count = 0
# (loop, event) of each runs_ended() that is waiting: a run ends in a thread, the event belongs to a loop
_waiters = []


@contextmanager
def track_run():
    """Count a run for as long as the block (or the decorated function) runs, in whatever thread."""
    global _count
    with _lock:
        _count += 1
    try:
        yield
    finally:
        with _lock:
            _count -= 1
            if _count == 0:
                for loop, event in _waiters:
                    loop.call_soon_threadsafe(event.set)


def runs_in_progress() -> int:
    """How many runs are in progress now."""
    return _count


async def runs_ended() -> None:
    """Return once no run is in progress, leaving the loop free for the runs meanwhile."""
    waiter = (asyncio.get_running_loop(), asyncio.Event())
    with _lock:
        if _count == 0:
            return
        _waiters.append(waiter)
    try:
        await waiter[1].wait()
    finally:
        with _lock:
            _waiters.remove(waiter)
