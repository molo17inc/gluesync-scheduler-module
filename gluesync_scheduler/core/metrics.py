#!/usr/bin/env python3
"""
 * This file is part of Gluesync Scheduler Module (aka Chronos).
 *
 * Gluesync Scheduler Module (aka Chronos) is dual-licensed under the following licenses:
 *
 * 1. GNU General Public License (GPL) Version 3
 *    You may use, modify, and distribute this software under the terms of the GPL v3.
 *    See the LICENSE-GPL file or <http://www.gnu.org/licenses/gpl-3.0.html> for details.
 *    This option is available at no cost, but any derivative works must also be licensed under GPL v3.
 *
 * 2. MOLO17 Commercial License
 *    Alternatively, you may use this software under the MOLO17 Commercial License,
 *    which includes a warranty and permits proprietary use. Contact MOLO17 at info@molo17.com
 *    for licensing terms and conditions.
 *
 * You must choose one of these licenses to use this software. Using this software implies
 * acceptance of one of these licenses. See the accompanying LICENSE files or contact
 * MOLO17 for more information.
 *
 * Copyright (C) 2026 MOLO17. All rights reserved.
"""

"""
Prometheus metrics for Chronos.

``GET /metrics`` is registered on the root app, like ``/health``: the reverse proxy
routes that publish ``/api/`` never expose it, and Prometheus scrapes it on the
internal network (``gluesync-chronos:1717``), the same way it scrapes Core Hub.

Two kinds of series live here:

* **Event metrics** (counters and histograms) are updated where the work happens:
  a schedule run, a chain step, a trigger-flow fire, a Core Hub request. They start
  at zero when Chronos starts, so read them with ``rate()`` / ``increase()``.
* **State metrics** (gauges) are computed at scrape time from the scheduler and the
  database: one series per schedule and per trigger flow with its last run, last
  success, next run and whether the last run failed. They survive a restart because
  the database does, so a dashboard can tell "never ran" from "Chronos restarted".

Recording must never break the code being measured: every ``record_*`` helper
swallows its own errors.
"""

import logging
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterable, Iterator, Optional

from fastapi import APIRouter
from fastapi.responses import Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    Info,
    generate_latest,
)
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

from gluesync_scheduler.version import __version__

logger = logging.getLogger(__name__)

router = APIRouter()

# Buckets sized for what Chronos actually waits on: a play/pause answers in well under
# a second, a snapshot or backup trigger in seconds, a sync chain step can wait up to
# its webhook timeout (default one hour).
_RUN_BUCKETS = (0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 900, 1800, 3600)
_HTTP_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300)

OUTCOME_SUCCESS = "success"
OUTCOME_FAILURE = "failure"
OUTCOME_ERROR = "error"  # raised an exception instead of returning a result

BUILD_INFO = Info("chronos_build", "Chronos version.")

JOB_RUNS = Counter(
    "chronos_job_runs_total",
    "Schedule runs executed, by task type, trigger (schedule or manual) and outcome.",
    ["task_type", "trigger", "outcome"],
)
JOB_RUN_DURATION = Histogram(
    "chronos_job_run_duration_seconds",
    "Time Chronos spent executing a schedule run, from start to Core Hub's answer. "
    "Chained events are not included: they run after the parent and are measured apart.",
    ["task_type", "outcome"],
    buckets=_RUN_BUCKETS,
)
MISSED_RUNS_REPLAYED = Counter(
    "chronos_missed_runs_replayed_total",
    "Runs that should have fired while Chronos was down and were replayed at start-up.",
)
CHAIN_RUNS = Counter(
    "chronos_chain_runs_total",
    "Schedule chains executed after a successful parent run, by outcome.",
    ["outcome"],
)
CHAIN_STEPS = Counter(
    "chronos_chain_steps_total",
    "Chained events executed, by task type, execution mode (sync waits for the previous "
    "step's completion callback, async does not) and outcome.",
    ["task_type", "mode", "outcome"],
)
CHAIN_SYNC_WAIT_TIMEOUTS = Counter(
    "chronos_chain_sync_wait_timeouts_total",
    "Sync chain steps that gave up waiting for the previous step's completion callback "
    "from Core Hub (webhook_timeout_seconds elapsed).",
)
TRIGGER_FIRES = Counter(
    "chronos_trigger_flow_fires_total",
    "Trigger flows fired, by source (manual, http, platform_event) and outcome.",
    ["source", "outcome"],
)
TRIGGER_DURATION = Histogram(
    "chronos_trigger_flow_duration_seconds",
    "Time a trigger flow took to run all of its actions.",
    ["source", "outcome"],
    buckets=_RUN_BUCKETS,
)
COREHUB_REQUESTS = Counter(
    "chronos_corehub_requests_total",
    "HTTP requests Chronos sent to Core Hub, by method and status class "
    "(2xx, 4xx, 5xx, timeout, error). Retries count as separate requests.",
    ["method", "status"],
)
COREHUB_REQUEST_DURATION = Histogram(
    "chronos_corehub_request_duration_seconds",
    "Core Hub response time seen by Chronos, per HTTP request.",
    ["method"],
    buckets=_HTTP_BUCKETS,
)
COREHUB_RETRIES = Counter(
    "chronos_corehub_retries_total",
    "Requests Chronos sent again: reason=unavailable after a 502/503, "
    "reason=unauthorized after a 401 and a token refresh.",
    ["reason"],
)
STARTED_AT = Gauge(
    "chronos_start_time_seconds",
    "Unix time Chronos started. now() minus this is the process uptime.",
)
STARTED_AT.set(time.time())


def _safe(fn):
    """Decorator: metric recording must never raise into the caller."""

    def wrapper(*args, **kwargs):
        try:
            fn(*args, **kwargs)
        except Exception:  # pragma: no cover - defensive
            logger.debug("Could not record a metric", exc_info=True)

    return wrapper


def _task_label(task_type) -> str:
    value = getattr(task_type, "value", task_type)
    return str(value) if value is not None else "unknown"


@_safe
def record_job_run(task_type, manual: bool, outcome: str, seconds: float) -> None:
    label = _task_label(task_type)
    JOB_RUNS.labels(label, "manual" if manual else "schedule", outcome).inc()
    JOB_RUN_DURATION.labels(label, outcome).observe(max(seconds, 0.0))


@_safe
def record_missed_run_replayed() -> None:
    MISSED_RUNS_REPLAYED.inc()


@_safe
def record_chain_run(success: bool) -> None:
    CHAIN_RUNS.labels(OUTCOME_SUCCESS if success else OUTCOME_FAILURE).inc()


@_safe
def record_chain_step(task_type, mode, success: bool) -> None:
    CHAIN_STEPS.labels(
        _task_label(task_type),
        _task_label(mode),
        OUTCOME_SUCCESS if success else OUTCOME_FAILURE,
    ).inc()


@_safe
def record_chain_sync_wait_timeout() -> None:
    CHAIN_SYNC_WAIT_TIMEOUTS.inc()


@_safe
def record_trigger_fire(source: str, outcome: str, seconds: float) -> None:
    TRIGGER_FIRES.labels(source or "unknown", outcome).inc()
    TRIGGER_DURATION.labels(source or "unknown", outcome).observe(max(seconds, 0.0))


def status_class(status_code: Optional[int]) -> str:
    if status_code is None:
        return "error"
    return f"{int(status_code) // 100}xx"


@_safe
def record_corehub_request(method: str, status: str, seconds: float) -> None:
    method = (method or "GET").upper()
    COREHUB_REQUESTS.labels(method, status).inc()
    COREHUB_REQUEST_DURATION.labels(method).observe(max(seconds, 0.0))


@_safe
def record_corehub_retry(reason: str) -> None:
    COREHUB_RETRIES.labels(reason).inc()


@contextmanager
def timed() -> Iterator[list]:
    """Yield a one-element list that holds the elapsed seconds once the block exits."""
    box = [0.0]
    started = time.monotonic()
    try:
        yield box
    finally:
        box[0] = time.monotonic() - started


def _epoch(value: Optional[datetime]) -> Optional[float]:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _last_failed(last_success: Optional[float], last_error: Optional[float]) -> float:
    """1 when the most recent outcome on record is an error, else 0."""
    if last_error is None:
        return 0.0
    if last_success is None:
        return 1.0
    return 1.0 if last_error >= last_success else 0.0


_STATE_FAMILIES = (
    "chronos_scheduler_running",
    "chronos_scheduler_registered_jobs",
    "chronos_corehub_connected",
    "chronos_schedule_enabled",
    "chronos_schedule_last_run_timestamp_seconds",
    "chronos_schedule_last_success_timestamp_seconds",
    "chronos_schedule_next_run_timestamp_seconds",
    "chronos_schedule_last_run_failed",
    "chronos_trigger_flow_enabled",
    "chronos_trigger_flow_last_fired_timestamp_seconds",
    "chronos_trigger_flow_last_fire_failed",
)


class StateCollector(Collector):
    """Gauges computed at scrape time from the scheduler and the database."""

    def describe(self) -> Iterable[GaugeMetricFamily]:
        # Without describe() the registry calls collect() at registration time, i.e. at
        # import, which would touch the scheduler and the database before start-up.
        return [GaugeMetricFamily(name, "") for name in _STATE_FAMILIES]

    def collect(self) -> Iterable[GaugeMetricFamily]:
        yield from self._process_state()
        yield from self._schedule_state()
        yield from self._trigger_flow_state()

    @staticmethod
    def _process_state() -> Iterable[GaugeMetricFamily]:
        from gluesync_scheduler.core.health import _corehub_connected, _scheduler_state

        running, jobs = _scheduler_state()
        up = GaugeMetricFamily(
            "chronos_scheduler_running",
            "1 while the APScheduler loop runs. 0 means no schedule will fire.",
        )
        up.add_metric([], 1.0 if running else 0.0)
        yield up

        registered = GaugeMetricFamily(
            "chronos_scheduler_registered_jobs",
            "Cron triggers currently registered in the scheduler (enabled schedules).",
        )
        registered.add_metric([], float(jobs or 0))
        yield registered

        connected = GaugeMetricFamily(
            "chronos_corehub_connected",
            "1 while the Gluesync SDK session to Core Hub is connected. While 0, runs "
            "that need Core Hub fail.",
        )
        connected.add_metric([], 1.0 if _corehub_connected() else 0.0)
        yield connected

    @staticmethod
    def _schedule_state() -> Iterable[GaugeMetricFamily]:
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import ScheduledJob

        labels = ["schedule_id", "schedule_name", "task_type", "pipeline_id"]
        info = GaugeMetricFamily(
            "chronos_schedule_enabled",
            "One series per schedule: 1 when enabled, 0 when disabled.",
            labels=labels,
        )
        last_run = GaugeMetricFamily(
            "chronos_schedule_last_run_timestamp_seconds",
            "Unix time of the schedule's last run, successful or not.",
            labels=labels,
        )
        last_ok = GaugeMetricFamily(
            "chronos_schedule_last_success_timestamp_seconds",
            "Unix time of the schedule's last successful run.",
            labels=labels,
        )
        next_run = GaugeMetricFamily(
            "chronos_schedule_next_run_timestamp_seconds",
            "Unix time the schedule fires next. Absent for disabled schedules.",
            labels=labels,
        )
        failed = GaugeMetricFamily(
            "chronos_schedule_last_run_failed",
            "1 when the schedule's most recent outcome is a failure (its own run or "
            "one of its chained events), 0 otherwise.",
            labels=labels,
        )
        db = None
        try:
            db = SessionLocal()
            for job in db.query(ScheduledJob).all():
                values = [
                    str(job.id),
                    job.name or "",
                    _task_label(job.task_type),
                    job.pipeline_id or "",
                ]
                info.add_metric(values, 1.0 if job.enabled else 0.0)
                started = _epoch(job.last_run)
                ok = _epoch(job.last_successful_run)
                err = _epoch(job.last_run_error_time)
                if started is not None:
                    last_run.add_metric(values, started)
                if ok is not None:
                    last_ok.add_metric(values, ok)
                nxt = _epoch(job.next_run)
                if job.enabled and nxt is not None:
                    next_run.add_metric(values, nxt)
                failed.add_metric(values, _last_failed(ok, err))
        except Exception:
            logger.exception("Could not read the schedules for /metrics")
        finally:
            if db is not None:
                db.close()
        yield from (info, last_run, last_ok, next_run, failed)

    @staticmethod
    def _trigger_flow_state() -> Iterable[GaugeMetricFamily]:
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import TriggerFlow

        labels = ["flow_id", "flow_name", "platform_event"]
        enabled = GaugeMetricFamily(
            "chronos_trigger_flow_enabled",
            "One series per trigger flow: 1 when enabled, 0 when disabled.",
            labels=labels,
        )
        last = GaugeMetricFamily(
            "chronos_trigger_flow_last_fired_timestamp_seconds",
            "Unix time the trigger flow last fired.",
            labels=labels,
        )
        failed = GaugeMetricFamily(
            "chronos_trigger_flow_last_fire_failed",
            "1 when the trigger flow's most recent fire failed, 0 otherwise.",
            labels=labels,
        )
        db = None
        try:
            db = SessionLocal()
            for flow in db.query(TriggerFlow).all():
                values = [str(flow.id), flow.name or "", flow.platform_event or "http"]
                enabled.add_metric(values, 1.0 if flow.enabled else 0.0)
                fired = _epoch(flow.last_triggered)
                if fired is not None:
                    last.add_metric(values, fired)
                failed.add_metric(
                    values,
                    _last_failed(_epoch(flow.last_successful_trigger), _epoch(flow.last_trigger_error_time)),
                )
        except Exception:
            logger.exception("Could not read the trigger flows for /metrics")
        finally:
            if db is not None:
                db.close()
        yield from (enabled, last, failed)


_state_collector: Optional[StateCollector] = None


def register_state_collector() -> None:
    """Register the scrape-time collector once (idempotent, safe under test reloads)."""
    global _state_collector
    if _state_collector is None:
        _state_collector = StateCollector()
        REGISTRY.register(_state_collector)
    try:
        BUILD_INFO.info({"version": str(__version__ or "unknown")})
    except Exception:  # pragma: no cover - defensive
        logger.debug("Could not set the build info", exc_info=True)


register_state_collector()


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Prometheus scrape endpoint (text exposition format)."""
    return Response(content=generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)
