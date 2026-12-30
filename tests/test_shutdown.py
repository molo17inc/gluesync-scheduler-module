#!/usr/bin/env python3
"""Every shutdown step runs with the default settings, and none of them holds the stop."""

import asyncio
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import app as app_module
from gluesync_scheduler.core import health_check as health_check_module
from gluesync_scheduler.core.health_check import CoreHubHealthCheck
from gluesync_scheduler.core.run_reporter import RunEventReporter
from gluesync_scheduler.core.runs_in_progress import track_run
from gluesync_scheduler.security import corehub_introspect


@pytest.fixture
async def stack():
    """A running health check and a real scheduler; the SDK client and the introspector are mocks."""
    with patch.dict(os.environ):
        os.environ.pop("CHRONOS_HEALTH_CHECK_ENABLED", None)  # the default: enabled
        health_check = CoreHubHealthCheck()
    scheduler = AsyncIOScheduler(timezone=timezone.utc)
    scheduler.start()
    sdk_client = MagicMock(is_initialized=False, shutdown=AsyncMock())
    introspector = MagicMock(aclose=AsyncMock())
    # Not the one of the process: the shutdown stops it for good
    post_event = MagicMock(return_value={"outcome": "answered", "status_code": 202})
    run_events = RunEventReporter(post=post_event)
    with patch.object(health_check, "_check_once", AsyncMock()), \
            patch.object(health_check_module, "health_check", health_check), \
            patch.object(app_module, "gluesync_sdk_client", sdk_client), \
            patch.object(app_module, "run_event_reporter", run_events), \
            patch.object(app_module, "scheduler_service", SimpleNamespace(scheduler=scheduler)), \
            patch.object(corehub_introspect, "get_introspector", return_value=introspector), \
            patch.object(app_module, "_corehub_link_task", None), \
            patch.object(app_module, "_catchup_task", None):
        health_check.start()
        await asyncio.sleep(0)  # the loop of the check is now in its sleep
        yield SimpleNamespace(health_check=health_check, scheduler=scheduler, sdk_client=sdk_client,
                              introspector=introspector, run_events=run_events, post_event=post_event)
        if scheduler.running:
            scheduler.shutdown(wait=False)
            await asyncio.sleep(0)


async def test_every_step_runs_with_a_running_health_check(stack):
    check_task = stack.health_check._task

    await asyncio.wait_for(app_module.shutdown_event(), timeout=5)

    assert check_task.cancelled()
    stack.introspector.aclose.assert_awaited_once()
    stack.sdk_client.shutdown.assert_awaited_once()
    assert not stack.scheduler.running


async def test_scheduler_is_stopped_before_the_sdk_disconnects(stack):
    """A run fired without the Core Hub link would fail."""
    running_at_disconnect = []
    stack.sdk_client.shutdown.side_effect = lambda: running_at_disconnect.append(stack.scheduler.running)

    await asyncio.wait_for(app_module.shutdown_event(), timeout=5)

    assert running_at_disconnect == [False]


@pytest.mark.parametrize("ends_in_time", [True, False])
async def test_sdk_stays_connected_for_a_run_in_progress(stack, ends_in_time):
    """A group job calls Core Hub from its thread with the SDK token, one call per group."""
    loop = asyncio.get_running_loop()
    started, release, ended = asyncio.Event(), threading.Event(), []
    ended_at_disconnect = []
    stack.sdk_client.shutdown.side_effect = lambda: ended_at_disconnect.append(list(ended))

    async def on_the_loop():
        return "answered"

    @track_run()
    def run():
        loop.call_soon_threadsafe(started.set)
        if not ends_in_time:
            release.wait(5)
        # A run may wait for a coroutine on this loop, so the shutdown must not block it
        ended.append(asyncio.run_coroutine_threadsafe(on_the_loop(), loop).result(timeout=5))

    stack.scheduler.add_job(run, next_run_time=datetime.now(timezone.utc))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        with patch.object(app_module, "RUNS_TIMEOUT_SECONDS", 5 if ends_in_time else 0.05):
            await asyncio.wait_for(app_module.shutdown_event(), timeout=8)
        assert ended_at_disconnect == ([["answered"]] if ends_in_time else [])
        assert not stack.scheduler.running
    finally:
        release.set()
    await loop.shutdown_default_executor()
    assert ended == ["answered"]


async def test_end_of_a_run_in_progress_is_reported_before_the_sdk_disconnects(stack, monkeypatch):
    """The event needs the SDK token, and Core Hub would otherwise show the run as never ended."""
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_ENABLED", "true")
    loop = asyncio.get_running_loop()
    started, steps = asyncio.Event(), []

    def slow_post(body, _timeout):
        time.sleep(0.1)
        steps.append(body["event"])
        return {"outcome": "answered", "status_code": 202}

    stack.post_event.side_effect = slow_post
    stack.sdk_client.shutdown.side_effect = lambda: steps.append("disconnect")

    @track_run()
    def run():
        loop.call_soon_threadsafe(started.set)
        time.sleep(0.2)
        stack.run_events.report({"event": "completed", "run": {"runId": "r1"}})

    stack.scheduler.add_job(run, next_run_time=datetime.now(timezone.utc))
    await asyncio.wait_for(started.wait(), timeout=5)
    await asyncio.wait_for(app_module.shutdown_event(), timeout=5)

    assert steps == ["completed", "disconnect"]
    assert not stack.run_events.report({"event": "started", "run": {"runId": "r2"}}), "stopped for good"


async def test_run_event_that_hangs_does_not_hold_the_stop(stack, monkeypatch):
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_ENABLED", "true")
    release = threading.Event()
    stack.post_event.side_effect = lambda *_: release.wait(5)
    try:
        assert stack.run_events.report({"event": "completed", "run": {"runId": "r1"}})
        with patch.object(app_module, "RUN_EVENTS_TIMEOUT_SECONDS", 0.05):
            await asyncio.wait_for(app_module.shutdown_event(), timeout=3)
    finally:
        release.set()
    stack.sdk_client.shutdown.assert_awaited_once()


async def test_run_still_queued_is_dropped(stack):
    """It never started, so the catch-up of the next start replays it."""
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    started, release, ran = asyncio.Event(), threading.Event(), []

    def job(name):
        ran.append(name)
        loop.call_soon_threadsafe(started.set)
        release.wait(5)

    now = datetime.now(timezone.utc)
    stack.scheduler.add_job(job, args=["running"], next_run_time=now)
    stack.scheduler.add_job(job, args=["queued"], next_run_time=now)
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        await asyncio.wait_for(app_module.shutdown_event(), timeout=5)
    finally:
        release.set()
    await loop.shutdown_default_executor()
    assert len(ran) == 1


async def test_sdk_disconnect_that_hangs_is_abandoned(stack):
    never = asyncio.Event()
    stack.sdk_client.shutdown.side_effect = never.wait

    with patch.object(app_module, "SDK_DISCONNECT_TIMEOUT_SECONDS", 0.05):
        await asyncio.wait_for(app_module.shutdown_event(), timeout=5)

    assert not stack.scheduler.running


async def test_catchup_is_cancelled(stack):
    catchup = asyncio.create_task(asyncio.Event().wait())
    with patch.object(app_module, "_catchup_task", catchup):
        await asyncio.wait_for(app_module.shutdown_event(), timeout=5)
    assert catchup.cancelled()


async def test_stop_still_propagates_a_cancellation_of_its_caller():
    health_check = CoreHubHealthCheck()
    cancelled, finish = asyncio.Event(), asyncio.Event()

    async def slow_to_stop():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await finish.wait()
            raise

    health_check._task = check_task = asyncio.create_task(slow_to_stop())
    await asyncio.sleep(0)
    caller = asyncio.create_task(health_check.stop())
    await asyncio.wait_for(cancelled.wait(), timeout=5)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(caller, timeout=5)
    finish.set()
    await asyncio.wait({check_task}, timeout=5)
    assert check_task.cancelled()
