"""The job runs in progress in this process.

The shutdown lets them end before it takes Core Hub away. APScheduler cannot tell: its shutdown cancels
the futures of the runs, while their threads go on.

The replays of missed runs ask here too: the database learns the outcome of a run only when it ends. What
the next start does with a run killed before that is in services/killed_runs.py.
"""

import asyncio
import threading
import time
from contextlib import contextmanager
from typing import List

_lock = threading.Lock()
_count = 0
# (loop, event) of each runs_ended() that is waiting: a run ends in a thread, the event belongs to a loop
_waiters = []


class JobRun:
    """A run in progress of a job, by hand or not, or the chained events after it."""

    def __init__(self, job_id: int, began: float):
        self.job_id = job_id
        self.began = began  # on the monotonic clock; that of the run, for its chained events
        self.ended = threading.Event()
        self.action = None  # what the job did in this run, since an edit may change it meanwhile


_job_runs: List[JobRun] = []
# The run that the current thread is in: track_job_run blocks can nest
_current = threading.local()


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


def start_job_run(job_id: int) -> JobRun:
    """Note a run of the job, or the chained events of the run this thread is in, until end_job_run."""
    parent = getattr(_current, "run", None)
    run = JobRun(job_id, parent.began if parent is not None else time.monotonic())
    with _lock:
        _job_runs.append(run)
    return run


def end_job_run(run: JobRun) -> None:
    with _lock:
        _job_runs.remove(run)
    run.ended.set()


@contextmanager
def track_job_run(job_id: int):
    """Note a run of the job for as long as the block runs, which includes storing its result."""
    run = start_job_run(job_id)
    outer, _current.run = getattr(_current, "run", None), run
    try:
        yield run
    finally:
        _current.run = outer
        end_job_run(run)


def job_runs_in_progress() -> List[JobRun]:
    """The runs in progress of every job, and the chained events of those that ended."""
    with _lock:
        return list(_job_runs)
