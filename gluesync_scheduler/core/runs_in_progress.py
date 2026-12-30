"""The job runs in progress, so that the shutdown can let them end before it takes Core Hub away.

APScheduler cannot tell: its shutdown cancels the futures of the runs, while their threads go on.
"""

import asyncio
import threading
from contextlib import contextmanager

_POLL_SECONDS = 0.05

_lock = threading.Lock()
_count = 0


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


async def wait_for_runs(timeout: float) -> int:
    """Wait at most timeout seconds for the runs in progress, leaving the loop free for them.

    Returns how many are still in progress.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while _count and loop.time() < deadline:
        await asyncio.sleep(_POLL_SECONDS)
    return _count
