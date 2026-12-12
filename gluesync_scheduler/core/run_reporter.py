# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
Best-effort delivery of Chronos run events to Core Hub (GS-1495).

Chronos posts each run's started, completed, failed and missed events to Core Hub, which emits them as
gluesync.chronos.run.* through its webhooks and email. Delivery never fails or delays a run: events go
through one background thread in the order they were reported, with a short timeout and a bounded queue.
A Core Hub without the endpoint is left alone for CHRONOS_RUN_EVENTS_RETRY_AFTER seconds before Chronos
tries again: 404, 405 and 501 (older than 2.3.4, told once at INFO), 403 (the module role is refused) and
a 2xx that is not a run-events reply (a UI catch-all answering HTML), the last two at WARNING. A 401 is
sent once more if the module token changed, else left alone for the shorter
CHRONOS_RUN_EVENTS_AUTH_RETRY_AFTER (the token may be about to refresh). No URL or no token yet is logged
once per window. Once an event of a run is dropped, its later events are dropped too.
"""

import logging
import os
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Optional, Union

logger = logging.getLogger(__name__)

RUN_EVENTS_PATH = "/api/modules/chronos/run-events"
UNSUPPORTED_STATUSES = (404, 405, 501)
# The module token or role refused: skipped and backed off like an older Core Hub, never refreshed per event
REFUSED_STATUSES = (401, 403)
MAX_PENDING_EVENTS = 500
MAX_DROPPED_RUNS = 1000
# Accepted even without a body; any other 2xx must carry accepted, duplicate or suppressed as JSON
ACCEPTED_STATUSES = (202, 204)

_TRUE_VALUES = ("true", "1", "t", "yes")

Body = Dict[str, Any]
# A body, or a callable that builds it on the delivery thread (it may read the database); None skips
BodySource = Union[Body, Callable[[], Optional[Body]]]


def run_events_enabled() -> bool:
    return os.getenv("CHRONOS_RUN_EVENTS_ENABLED", "true").strip().lower() in _TRUE_VALUES


def _float_setting(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except ValueError:
        logger.warning("%s is not a number; using %s", name, default)
        return default
    return value if value > 0 else default


def run_events_timeout_seconds() -> float:
    return _float_setting("CHRONOS_RUN_EVENTS_TIMEOUT", 5.0)


def run_events_retry_after_seconds() -> float:
    return _float_setting("CHRONOS_RUN_EVENTS_RETRY_AFTER", 600.0)


def run_events_auth_retry_after_seconds() -> float:
    return _float_setting("CHRONOS_RUN_EVENTS_AUTH_RETRY_AFTER", 60.0)


def _post_to_core_hub(body: Body, timeout: float):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    return CoreHubClient().post_run_event(RUN_EVENTS_PATH, body, timeout)


def _run_id(body: Optional[Body]) -> Optional[str]:
    run = (body or {}).get("run") if isinstance(body, dict) else None
    value = run.get("runId") if isinstance(run, dict) else None
    return str(value) if value else None


OUTCOME_ANSWERED = "answered"


def _answered_status(result: Dict[str, Any]) -> Optional[int]:
    """The HTTP status of a post that Core Hub answered; None for every other outcome."""
    return result.get("status_code") if result.get("outcome") == OUTCOME_ANSWERED else None


class RunEventReporter:
    """Queues run events and posts them to Core Hub on one background thread."""

    def __init__(self, post: Callable[[Body, float], Any] = _post_to_core_hub,
                 clock: Callable[[], float] = time.monotonic):
        self._post = post
        self._clock = clock
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        self._executor: Optional[ThreadPoolExecutor] = None
        self._pending = 0
        self._stopped = False
        self._unsupported_until = 0.0
        self._unsupported_announced = False
        self._warned_until: Dict[str, float] = {}
        # Runs with an event not delivered: their later events are dropped too, so Core Hub never sees half a run
        self._dropped_runs: "OrderedDict[str, None]" = OrderedDict()

    def backing_off(self) -> bool:
        return self._clock() < self._unsupported_until

    def _remember_dropped_locked(self, run_id: Optional[str]) -> None:
        if run_id is None:
            return
        self._dropped_runs[run_id] = None
        self._dropped_runs.move_to_end(run_id)
        while len(self._dropped_runs) > MAX_DROPPED_RUNS:
            self._dropped_runs.popitem(last=False)

    def _remember_dropped(self, run_id: Optional[str]) -> None:
        with self._lock:
            self._remember_dropped_locked(run_id)

    def _is_dropped(self, run_id: Optional[str]) -> bool:
        with self._lock:
            return run_id is not None and run_id in self._dropped_runs

    def report(self, source: BodySource) -> bool:
        """Queue one event; True when queued. Never raises and never waits on Core Hub."""
        if not run_events_enabled():
            return False
        run_id = _run_id(source) if isinstance(source, dict) else None
        with self._lock:
            if self._stopped:
                return False
            if self.backing_off() or self._pending >= MAX_PENDING_EVENTS:
                if not self.backing_off():
                    logger.warning("Dropping a Chronos run event: %d events already wait for Core Hub", self._pending)
                self._remember_dropped_locked(run_id)
                return False
            if run_id is not None and run_id in self._dropped_runs:
                return False
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="chronos-run-events")
            self._pending += 1
            executor = self._executor
        try:
            future = executor.submit(self._deliver, source)
        except RuntimeError:
            # The executor was shut down (Chronos is stopping): the event is dropped
            logger.info("Chronos is stopping: run event not sent to Core Hub")
            self._done()
            return False
        future.add_done_callback(self._on_future_done)
        return True

    def _on_future_done(self, future) -> None:
        # A queued event cancelled by shutdown never ran _deliver: count it as handled
        if future.cancelled():
            self._done()

    def _done(self) -> None:
        with self._lock:
            self._pending -= 1
            if self._pending <= 0:
                self._idle.notify_all()

    def _deliver(self, source: BodySource) -> None:
        run_id = None
        try:
            if self.backing_off():
                return
            body = source() if callable(source) else source
            if not body:
                return
            run_id = _run_id(body)
            if self.backing_off() or self._is_dropped(run_id):
                self._remember_dropped(run_id)
                return
            self._handle_result(body, self._post(body, run_events_timeout_seconds()))
        except Exception:
            self._remember_dropped(run_id)
            logger.exception("Could not send a Chronos run event to Core Hub")
        finally:
            self._done()

    def _handle_result(self, body: Body, result) -> None:
        result = result if isinstance(result, dict) else {}
        event = body.get("event")
        run_id = _run_id(body)
        status_code = _answered_status(result)
        if self._accepted(status_code, result):
            if self._unsupported_announced:
                logger.info("Core Hub accepts Chronos run events again")
                self._unsupported_announced = False
            logger.debug("Run event %s of run %s sent to Core Hub", event, run_id)
            return
        self._remember_dropped(run_id)
        if status_code in UNSUPPORTED_STATUSES + REFUSED_STATUSES or self._is_success(status_code):
            # A 2xx that is not a run-events reply (HTML from a UI catch-all) is an older Core Hub too
            self._mark_unsupported(status_code)
            return
        self._log_not_sent(event, run_id, result)

    @staticmethod
    def _is_success(status_code) -> bool:
        return isinstance(status_code, int) and 200 <= status_code < 300

    @classmethod
    def _accepted(cls, status_code, result: Dict[str, Any]) -> bool:
        """202/204 is an accept even with an empty body; any other 2xx must be a JSON run-events reply."""
        if not cls._is_success(status_code):
            return False
        return status_code in ACCEPTED_STATUSES or bool(result.get("recognised"))

    def _warn_once_per_window(self, key: str, message: str, *args) -> None:
        now = self._clock()
        if now < self._warned_until.get(key, 0.0):
            return
        self._warned_until[key] = now + run_events_retry_after_seconds()
        logger.warning(message, *args)

    def _log_not_sent(self, event, run_id, result: Dict[str, Any]) -> None:
        outcome = result.get("outcome")
        message = str(result.get("message") or "")[:300]
        if outcome in ("no_url", "no_token"):
            self._warn_once_per_window(
                outcome, "Run events not sent (%s): %s; later events are tried again", outcome, message
            )
        elif outcome == "timeout":
            logger.warning("Run event %s of run %s not confirmed: Core Hub did not answer in time (%s)",
                           event, run_id, message)
        elif outcome == OUTCOME_ANSWERED:
            logger.warning("Core Hub refused run event %s of run %s (HTTP %s): %s",
                           event, run_id, _answered_status(result), message)
        elif outcome == "exception":
            logger.warning("Run event %s of run %s not sent: %s", event, run_id, message)
        else:
            logger.warning("Run event %s of run %s not sent: %s", event, run_id, message)

    def _mark_unsupported(self, status_code) -> None:
        retry_after = (
            run_events_auth_retry_after_seconds() if status_code == 401 else run_events_retry_after_seconds()
        )
        self._unsupported_until = self._clock() + retry_after
        if status_code in REFUSED_STATUSES:
            # Once per back-off window: the module token or its role is not accepted for run events
            logger.warning(
                "Core Hub refused Chronos run events (HTTP %s): check the Chronos module token and role; "
                "Chronos runs go on without run events, next try in %.0f s",
                status_code,
                retry_after,
            )
            self._unsupported_announced = True
            return
        if self._is_success(status_code):
            logger.warning(
                "Core Hub answered the run-events endpoint with HTTP %s but not with a run-events reply "
                "(a UI catch-all?): treated as older than 2.3.4, next try in %.0f s",
                status_code,
                retry_after,
            )
            self._unsupported_announced = True
            return
        if not self._unsupported_announced:
            logger.info(
                "Core Hub has no run-events endpoint (HTTP %s; older than 2.3.4): "
                "Chronos runs go on without run events, next try in %.0f s",
                status_code,
                retry_after,
            )
            self._unsupported_announced = True

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait until every queued event was handled; True when the queue is empty (tests, shutdown)."""
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._pending > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._idle.wait(remaining)
        return True

    def shutdown(self) -> None:
        """Stop for good: refuse new events, drop what is still queued and let the thread end."""
        with self._lock:
            self._stopped = True
            executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)


reporter = RunEventReporter()
