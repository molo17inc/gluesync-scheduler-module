#!/usr/bin/env python3
"""A stop is known from its signal on, before uvicorn drains the requests in progress."""

import os
import signal
import sys
import threading

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import stop_signal


@pytest.fixture
def handled(monkeypatch):
    """The signals a handler like uvicorn's got; the handlers of the test run are put back."""
    signals = []
    previous = {sig: signal.getsignal(sig) for sig in stop_signal.HANDLED_SIGNALS}
    monkeypatch.setattr(stop_signal, "_stopping", False)
    for sig in previous:
        signal.signal(sig, lambda signum, frame: signals.append((signum, stop_signal.is_stopping())))
    yield signals
    for sig, handler in previous.items():
        signal.signal(sig, handler)


@pytest.mark.parametrize("sig", stop_signal.HANDLED_SIGNALS)
def test_stop_signal_is_noted_and_passed_on(handled, sig):
    stop_signal.watch_stop_signals()
    assert not stop_signal.is_stopping()

    signal.raise_signal(sig)

    assert stop_signal.is_stopping()
    assert handled == [(sig, True)]


def test_default_action_of_a_signal_is_kept(handled):
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    stop_signal.watch_stop_signals()
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL


def test_other_threads_leave_the_handlers_alone(handled):
    before = signal.getsignal(signal.SIGTERM)
    errors = []

    def watch():
        try:
            stop_signal.watch_stop_signals()
        except ValueError as e:
            errors.append(e)

    thread = threading.Thread(target=watch)
    thread.start()
    thread.join()
    assert errors == []
    assert signal.getsignal(signal.SIGTERM) is before
