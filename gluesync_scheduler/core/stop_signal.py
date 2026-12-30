"""Whether a stop of Chronos has begun.

The shutdown event of the app is too late to know: uvicorn sends it after it closed its port and
waited for the requests in progress, and a job run started in between would fail, since it calls the
API of Chronos itself. Scheduled runs are left to the next start instead.
"""

import signal
import threading

from uvicorn.server import HANDLED_SIGNALS

# A plain flag: a lock taken in a signal handler could already be held by the code it interrupted
_stopping = False


class RunLeftToNextStart(Exception):
    """The stop closed the API of Chronos before a scheduled run could reach it.

    Nothing was done nor recorded, so the fire is still due and the next start replays it.
    """


def is_stopping() -> bool:
    """True from the moment the process was told to stop."""
    return _stopping


def _note_stop_then(handler):
    def note_stop(signum, frame):
        global _stopping
        _stopping = True
        handler(signum, frame)
    return note_stop


def watch_stop_signals() -> None:
    """Note a stop signal before the handler of uvicorn gets it; call once uvicorn has set its own.

    Uvicorn puts back the handlers it found when it ends, so nothing is undone here.
    """
    if threading.current_thread() is not threading.main_thread():
        return  # signal handlers belong to the main thread; uvicorn sets none elsewhere either
    for sig in HANDLED_SIGNALS:
        handler = signal.getsignal(sig)
        if callable(handler):
            signal.signal(sig, _note_stop_then(handler))
