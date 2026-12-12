# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
Best-effort delivery of Chronos run events to Core Hub (GS-1495).

Chronos posts each run's started, completed, failed and missed events to Core Hub, which emits them as
gluesync.chronos.run.* through its webhooks and email. Delivery never fails or delays a run: events go
through one background thread in the order they were reported, with a short timeout and a bounded queue.
A Core Hub without the endpoint (404, 405 or 501: older than 2.3.4) is told once at INFO and left alone
for CHRONOS_RUN_EVENTS_RETRY_AFTER seconds before Chronos tries again.
"""

import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Optional, Union

logger = logging.getLogger(__name__)

RUN_EVENTS_PATH = "/api/modules/chronos/run-events"
UNSUPPORTED_STATUSES = (404, 405, 501)
MAX_PENDING_EVENTS = 500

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


def _post_to_core_hub(body: Body, timeout: float):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    return CoreHubClient().fetch_core_hub(
        RUN_EVENTS_PATH,
        method="POST",
        body=body,
        timeout=timeout,
        raw=True,
        retry_unavailable=False,
        quiet_statuses=UNSUPPORTED_STATUSES,
    )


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
        self._unsupported_until = 0.0
        self._unsupported_announced = False

    def backing_off(self) -> bool:
        return self._clock() < self._unsupported_until

    def report(self, source: BodySource) -> bool:
        """Queue one event; True when queued. Never raises and never waits on Core Hub."""
        if not run_events_enabled() or self.backing_off():
            return False
        with self._lock:
            if self._pending >= MAX_PENDING_EVENTS:
                logger.warning("Dropping a Chronos run event: %d events already wait for Core Hub", self._pending)
                return False
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="chronos-run-events")
            self._pending += 1
            executor = self._executor
        try:
            executor.submit(self._deliver, source)
        except RuntimeError:
            # The executor was shut down (Chronos is stopping): the event is dropped
            logger.info("Chronos is stopping: run event not sent to Core Hub")
            self._done()
            return False
        return True

    def _done(self) -> None:
        with self._lock:
            self._pending -= 1
            if self._pending <= 0:
                self._idle.notify_all()

    def _deliver(self, source: BodySource) -> None:
        try:
            if self.backing_off():
                return
            body = source() if callable(source) else source
            if not body:
                return
            self._handle_result(body, self._post(body, run_events_timeout_seconds()))
        except Exception:
            logger.exception("Could not send a Chronos run event to Core Hub")
        finally:
            self._done()

    def _handle_result(self, body: Body, result) -> None:
        event = body.get("event")
        run_id = (body.get("run") or {}).get("runId")
        if result is None:
            logger.warning("Run event %s of run %s not sent: Core Hub URL unknown", event, run_id)
            return
        if isinstance(result, dict) and result.get("status") == "error":
            status_code = result.get("status_code")
            if status_code in UNSUPPORTED_STATUSES:
                self._mark_unsupported(status_code)
                return
            message = str(result.get("message") or "")[:300]
            logger.warning(
                "Core Hub refused run event %s of run %s (HTTP %s): %s", event, run_id, status_code, message
            )
            return
        if self._unsupported_announced:
            logger.info("Core Hub accepts Chronos run events again")
            self._unsupported_announced = False
        logger.debug("Run event %s of run %s sent to Core Hub", event, run_id)

    def _mark_unsupported(self, status_code) -> None:
        retry_after = run_events_retry_after_seconds()
        self._unsupported_until = self._clock() + retry_after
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
        """Drop what is still queued and let the thread end; called when Chronos stops."""
        with self._lock:
            executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)


reporter = RunEventReporter()
