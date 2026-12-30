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
 * Copyright (C) 2025 MOLO17. All rights reserved.

GSSD-1457 acceptance tests: catch-up of runs missed while Chronos was down.

At startup the latest fire time that passed since the job's persisted next_run
is replayed once when it is at most MISFIRE_GRACE_SECONDS old (a pipeline_exit_maintenance
job whatever its age), oldest first across jobs. The conftest stub of the scheduler module stays in sys.modules; the
real module is loaded from its file under a private name.
"""

import asyncio
import contextlib
import importlib.util
import logging
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import app as app_module, runs_in_progress
from gluesync_scheduler.core.job_changes import catch_up_ended
from gluesync_scheduler.core.timezone_utils import get_zone
from gluesync_scheduler.db import database
from gluesync_scheduler.models import visualize_refresh
from gluesync_scheduler.models.models import Base, ChainedJobEvent, STATE_TASK_TYPES, ScheduledJob, TaskType
from gluesync_scheduler.models.schemas import JobCreate, JobUpdate
from gluesync_scheduler.services import job_service, pipeline_changes, run_events
from gluesync_scheduler.services.chain_execution_service import chain_execution_service

SERVICE_FILE = os.path.join(
    os.path.dirname(__file__), "..", "gluesync_scheduler", "services", "scheduler_service.py"
)

UTC = timezone.utc
GRACE = timedelta(seconds=3600)


@pytest.fixture(scope="module")
def module(tmp_path_factory):
    previous_log_dir = os.environ.get("CRON_LOG_DIR")
    os.environ["CRON_LOG_DIR"] = str(tmp_path_factory.mktemp("cron_logs"))
    loop = asyncio.new_event_loop()

    async def _import_real_module():
        # The module starts an AsyncIOScheduler at import time, which needs a running loop
        spec = importlib.util.spec_from_file_location("_real_scheduler_service_catchup", SERVICE_FILE)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    mod = loop.run_until_complete(_import_real_module())
    yield mod
    try:
        mod.SchedulerService.get_instance().scheduler.shutdown(wait=False)
    finally:
        mod.SchedulerService._instance = None
        loop.close()
        if previous_log_dir is None:
            os.environ.pop("CRON_LOG_DIR", None)
        else:
            os.environ["CRON_LOG_DIR"] = previous_log_dir


def make_job(job_id=1, cron="30 12 * * *", tz="UTC", next_run=None, last_run=None, name=None, day_or=True,
             task_type=None, missed_run_at=None):
    return SimpleNamespace(
        id=job_id, name=name or f"job-{job_id}", cron_expression=cron, timezone_name=tz,
        day_or=day_or, next_run=next_run, last_run=last_run, task_type=task_type, missed_run_at=missed_run_at,
        missed_run_succeeded=None, missed_run_undone=None,
    )


def trigger_of(module, job):
    return module._trigger_for_job(job)[0]


def latest(module, job, now):
    return module.latest_missed_fire(trigger_of(module, job), job.next_run, job.last_run, now)


# ---------------------------------------------------------------------------
# latest_missed_fire
# ---------------------------------------------------------------------------

def test_grace_constant_is_shared(module):
    assert module.MISFIRE_GRACE_SECONDS == 3600
    scheduler = module.SchedulerService.get_instance().scheduler
    assert scheduler._job_defaults["misfire_grace_time"] == module.MISFIRE_GRACE_SECONDS


def test_no_miss_when_next_run_is_in_the_future(module):
    job = make_job(next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    assert latest(module, job, datetime(2026, 6, 10, 12, 0, tzinfo=UTC)) is None


def test_no_miss_without_persisted_next_run(module):
    job = make_job(next_run=None)
    assert latest(module, job, datetime(2026, 6, 10, 12, 40, tzinfo=UTC)) is None


def test_miss_within_window_is_replayed(module):
    job = make_job(next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    assert latest(module, job, now) == datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    assert [(r.job_id, r.fire_time) for r in module.plan_missed_runs([job], now)] == [
        (1, datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    ]


def test_miss_older_than_the_window_is_skipped(module, caplog):
    job = make_job(job_id=7, name="nightly", next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 30, tzinfo=UTC) + GRACE + timedelta(seconds=1)
    with caplog.at_level("WARNING"):
        assert module.plan_missed_runs([job], now) == []
    assert "job 7 'nightly'" in caplog.text
    assert "2026-06-10T12:30:00" in caplog.text


def test_miss_exactly_at_the_window_edge_is_replayed(module):
    job = make_job(next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 30, tzinfo=UTC) + GRACE
    assert len(module.plan_missed_runs([job], now)) == 1


def test_several_missed_fires_coalesce_to_the_latest(module):
    job = make_job(cron="*/10 * * * *", next_run=datetime(2026, 6, 10, 12, 0, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 47, tzinfo=UTC)
    assert latest(module, job, now) == datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    plan = module.plan_missed_runs([job], now)
    assert [r.fire_time for r in plan] == [datetime(2026, 6, 10, 12, 40, tzinfo=UTC)]


def test_long_downtime_of_a_frequent_job_replays_the_latest_fire(module):
    job = make_job(cron="* * * * *", next_run=datetime(2026, 6, 1, 0, 0, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 0, 30, tzinfo=UTC)
    assert latest(module, job, now) == datetime(2026, 6, 10, 12, 0, tzinfo=UTC)
    assert len(module.plan_missed_runs([job], now)) == 1


def test_last_run_at_or_after_the_missed_fire_means_it_already_ran(module):
    fire = datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    ran_after = make_job(next_run=fire, last_run=fire + timedelta(seconds=2))
    ran_exactly = make_job(next_run=fire, last_run=fire)
    ran_before = make_job(next_run=fire, last_run=fire - timedelta(days=1))
    assert latest(module, ran_after, now) is None
    assert latest(module, ran_exactly, now) is None
    assert latest(module, ran_before, now) == fire


def test_naive_database_datetimes_are_utc(module):
    job = make_job(
        next_run=datetime(2026, 6, 10, 12, 30),          # naive, as SQLite returns them
        last_run=datetime(2026, 6, 9, 12, 30, 1),
    )
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    assert latest(module, job, now) == datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    assert latest(module, job, datetime(2026, 6, 10, 12, 40)) == datetime(2026, 6, 10, 12, 30, tzinfo=UTC)


def test_job_timezone_is_honoured(module):
    # 14:30 Europe/Rome in June is 12:30 UTC
    job = make_job(cron="30 14 * * *", tz="Europe/Rome", next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    assert latest(module, job, datetime(2026, 6, 10, 12, 40, tzinfo=UTC)) == datetime(2026, 6, 10, 12, 30, tzinfo=UTC)


def test_day_or_cron_is_honoured(module):
    # day 15 OR Monday: 2026-06-15 is a Monday, 2026-06-08 a Monday, 2026-06-10 neither
    job = make_job(cron="0 6 15 * 1", next_run=datetime(2026, 6, 1, 6, 0, tzinfo=UTC))
    assert latest(module, job, datetime(2026, 6, 10, 6, 30, tzinfo=UTC)) == datetime(2026, 6, 8, 6, 0, tzinfo=UTC)
    job_and = make_job(cron="0 6 15 * 1", day_or=False, next_run=datetime(2026, 6, 1, 6, 0, tzinfo=UTC))
    assert latest(module, job_and, datetime(2026, 6, 10, 6, 30, tzinfo=UTC)) is None


def test_dst_fall_back_europe_rome(module):
    # 2026-10-25 03:10 CET (02:10 UTC), right after the clocks went back at 03:00 CEST
    job = make_job(cron="10 3 * * 0", tz="Europe/Rome", next_run=datetime(2026, 10, 25, 2, 10, tzinfo=UTC))
    fire = datetime(2026, 10, 25, 2, 10, tzinfo=UTC)
    assert latest(module, job, datetime(2026, 10, 25, 2, 40, tzinfo=UTC)) == fire
    # the customer's restart at 06:03 CET (05:03 UTC) is beyond the window: skipped
    assert module.plan_missed_runs([job], datetime(2026, 10, 25, 5, 3, tzinfo=UTC)) == []
    # a daily 01:50 job stored with the CEST fire time (23:50 UTC on the 24th) ran before the freeze
    enter = make_job(2, "50 1 * * 0", "Europe/Rome",
                     next_run=datetime(2026, 10, 24, 23, 50, tzinfo=UTC),
                     last_run=datetime(2026, 10, 24, 23, 50, 1, tzinfo=UTC))
    assert latest(module, enter, datetime(2026, 10, 25, 2, 40, tzinfo=UTC)) is None


def test_dst_wall_clock_job_after_fall_back_is_not_duplicated(module):
    # Daily 02:30 Rome: next_run 02:30 CET on the 26th (01:30 UTC), restart 20 minutes later
    job = make_job(cron="30 2 * * *", tz="Europe/Rome", next_run=datetime(2026, 10, 26, 1, 30, tzinfo=UTC))
    assert latest(module, job, datetime(2026, 10, 26, 1, 50, tzinfo=UTC)) == datetime(2026, 10, 26, 1, 30, tzinfo=UTC)


# ---------------------------------------------------------------------------
# plan_missed_runs
# ---------------------------------------------------------------------------

def test_plan_is_ordered_by_fire_time_across_jobs(module):
    now = datetime(2026, 6, 10, 22, 55, tzinfo=UTC)
    start = make_job(1, "30 22 * * *", name="start", next_run=datetime(2026, 6, 10, 22, 30, tzinfo=UTC))
    stop = make_job(2, "0 22 * * *", name="stop", next_run=datetime(2026, 6, 10, 22, 0, tzinfo=UTC))
    later = make_job(3, "45 22 * * *", name="later", next_run=datetime(2026, 6, 10, 22, 45, tzinfo=UTC))
    skipped = make_job(4, "0 6 * * *", name="old", next_run=datetime(2026, 6, 10, 6, 0, tzinfo=UTC))
    future = make_job(5, "0 23 * * *", name="future", next_run=datetime(2026, 6, 11, 23, 0, tzinfo=UTC))
    plan = module.plan_missed_runs([start, later, skipped, future, stop], now)
    # oldest fire first (22:00 stop, 22:30 start, 22:45), whatever the order of the jobs
    assert [r.job_id for r in plan] == [2, 1, 3]
    assert [r.job_name for r in plan] == ["stop", "start", "later"]


def test_plan_survives_a_broken_job(module, caplog):
    broken = make_job(1, "not a cron", next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    bad_tz = make_job(2, tz="Mars/Olympus", next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    good = make_job(3, next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    with caplog.at_level("ERROR"):
        plan = module.plan_missed_runs([broken, bad_tz, good], datetime(2026, 6, 10, 12, 40, tzinfo=UTC))
    assert [r.job_id for r in plan] == [3]
    assert "job 1" in caplog.text
    assert "job 2" in caplog.text


def test_job_in_a_timezone_east_of_utc_missed_ten_minutes_ago_is_replayed(module):
    # next_run is stored as UTC (naive in SQLite): 03:10 CET on the fall-back day is 02:10 UTC.
    # Read as local wall time it would look 1 h later, "not yet due", and the miss would be skipped.
    job = make_job(cron="10 3 * * 0", tz="Europe/Rome", next_run=datetime(2026, 10, 25, 2, 10))
    now = datetime(2026, 10, 25, 2, 20, tzinfo=UTC)
    assert latest(module, job, now) == datetime(2026, 10, 25, 2, 10, tzinfo=UTC)
    assert [(r.job_id, r.fire_time) for r in module.plan_missed_runs([job], now)] == [
        (1, datetime(2026, 10, 25, 2, 10, tzinfo=UTC))
    ]
    summer = make_job(cron="30 14 * * *", tz="Europe/Rome", next_run=datetime(2026, 6, 10, 12, 30))
    assert len(module.plan_missed_runs([summer], datetime(2026, 6, 10, 12, 40, tzinfo=UTC))) == 1


# ---------------------------------------------------------------------------
# maintenance exit: replayed whatever its age
# ---------------------------------------------------------------------------

EXIT = TaskType.PIPELINE_EXIT_MAINTENANCE


def test_exit_maintenance_missed_three_hours_ago_is_replayed_and_others_are_skipped(module, caplog):
    # the customer case: 03:10 CET exit missed, Chronos restarted at 06:03 CET (05:03 UTC)
    now = datetime(2026, 10, 25, 5, 3, tzinfo=UTC)
    fire = datetime(2026, 10, 25, 2, 10, tzinfo=UTC)
    stored = datetime(2026, 10, 25, 2, 10)
    exit_job = make_job(1, "10 3 * * 0", "Europe/Rome", next_run=stored, name="exit", task_type=EXIT)
    start_job = make_job(2, "10 3 * * 0", "Europe/Rome", next_run=stored, name="start",
                         task_type=TaskType.PIPELINE_START)
    untyped = make_job(3, "10 3 * * 0", "Europe/Rome", next_run=stored, name="untyped")
    with caplog.at_level("INFO"):
        plan = module.plan_missed_runs([start_job, exit_job, untyped], now)
    assert [(r.job_id, r.fire_time) for r in plan] == [(1, fire)]
    assert "job 2 'start'" in caplog.text
    assert "beyond the 3600s catch-up window" in caplog.text
    assert "Job 1 'exit'" in caplog.text
    assert "catch-up window is waived" in caplog.text


@pytest.mark.parametrize("downtime", [timedelta(hours=3), timedelta(days=3)], ids=["3h", "3d"])
def test_weekly_exit_maintenance_missed_long_ago_is_found_and_replayed(module, downtime):
    # weekly job: no fire in the last hour, so the scan has to start from the persisted next_run
    fire = datetime(2026, 10, 25, 2, 10, tzinfo=UTC)
    job = make_job(1, "10 3 * * 0", "Europe/Rome", next_run=fire.replace(tzinfo=None), task_type=EXIT)
    now = fire + downtime
    assert latest(module, job, now) == fire
    assert [(r.job_id, r.fire_time) for r in module.plan_missed_runs([job], now)] == [(1, fire)]


def test_exit_maintenance_missed_for_weeks_replays_only_the_latest_fire(module):
    job = make_job(1, "10 3 * * 0", "Europe/Rome", next_run=datetime(2026, 10, 4, 1, 10), task_type=EXIT)
    now = datetime(2026, 10, 28, 8, 0, tzinfo=UTC)
    assert [r.fire_time for r in module.plan_missed_runs([job], now)] == [datetime(2026, 10, 25, 2, 10, tzinfo=UTC)]


def test_exit_maintenance_that_already_ran_is_not_replayed(module):
    fire = datetime(2026, 10, 25, 2, 10, tzinfo=UTC)
    job = make_job(1, "10 3 * * 0", "Europe/Rome", next_run=fire.replace(tzinfo=None), task_type=EXIT,
                   last_run=fire + timedelta(seconds=1))
    assert module.plan_missed_runs([job], fire + timedelta(hours=3)) == []


def test_exit_maintenance_with_a_future_next_run_is_not_replayed(module):
    job = make_job(1, "10 3 * * 0", "Europe/Rome", next_run=datetime(2026, 11, 1, 2, 10), task_type=EXIT)
    assert module.plan_missed_runs([job], datetime(2026, 10, 25, 5, 3, tzinfo=UTC)) == []


def test_waived_exit_replay_is_still_ordered_by_fire_time_with_the_others(module):
    now = datetime(2026, 10, 25, 5, 3, tzinfo=UTC)
    exit_job = make_job(1, "10 2 * * *", "UTC", next_run=datetime(2026, 10, 25, 2, 10), name="exit", task_type=EXIT)
    recent = make_job(2, "20 4 * * *", "UTC", next_run=datetime(2026, 10, 25, 4, 20), name="enter",
                      task_type=TaskType.PIPELINE_ENTER_MAINTENANCE)
    old_enter = make_job(3, "50 1 * * *", "UTC", next_run=datetime(2026, 10, 25, 1, 50), name="old enter",
                         task_type=TaskType.PIPELINE_ENTER_MAINTENANCE)
    plan = module.plan_missed_runs([recent, old_enter, exit_job], now)
    # oldest fire first; the 3 h old enter is beyond the window, the 3 h old exit is not
    assert [r.job_name for r in plan] == ["exit", "enter"]


# ---------------------------------------------------------------------------
# run_missed
# ---------------------------------------------------------------------------

async def test_run_missed_executes_in_order_and_survives_failures(module, monkeypatch):
    service = module.SchedulerService.get_instance()
    calls = []

    def fake_execute(job_id, job_name, due):
        calls.append((job_id, job_name, threading.current_thread() is threading.main_thread()))
        if job_id == 2:
            raise RuntimeError("boom")
        return True

    monkeypatch.setattr(service, "_execute_job", fake_execute)
    # These jobs are in no database
    monkeypatch.setattr(service, "_still_waiting", lambda run: True)
    monkeypatch.setattr(service, "_forget_missed_run", lambda run: None)
    fire = datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    plan = [module.MissedRun(fire, 1, "a"), module.MissedRun(fire, 2, "b"), module.MissedRun(fire, 3, "c")]
    await service.run_missed(plan)
    assert [(c[0], c[1]) for c in calls] == [(1, "a"), (2, "b"), (3, "c")]
    assert not any(c[2] for c in calls), "replays must not block the event loop thread"


# ---------------------------------------------------------------------------
# GS-1495: missed runs reported to Core Hub
# ---------------------------------------------------------------------------

def test_skipped_misses_are_collected_for_the_missed_report(module):
    job = make_job(job_id=7, name="nightly", next_run=datetime(2026, 6, 10, 12, 30, tzinfo=UTC))
    now = datetime(2026, 6, 10, 12, 30, tzinfo=UTC) + GRACE + timedelta(seconds=1)
    skipped = []
    assert module.plan_missed_runs([job], now, skipped=skipped) == []
    assert [(r.job_id, r.fire_time) for r in skipped] == [(7, datetime(2026, 6, 10, 12, 30, tzinfo=UTC))]


def test_replay_runs_as_the_catch_up_run_of_the_missed_fire(module, monkeypatch):
    from gluesync_scheduler.core import run_context
    service = module.SchedulerService.get_instance()
    seen = []
    monkeypatch.setattr(service, "_still_waiting", lambda run: True)
    monkeypatch.setattr(service, "_execute_job", lambda job_id, name, due: seen.append(run_context.current()))
    fire = datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    asyncio.run(service.run_missed([module.MissedRun(fire, 3, "job-3")]))
    assert seen[0].schedule_id == "3"
    assert seen[0].catch_up_due_at == fire
    assert seen[0].run_id


def test_fire_missed_while_running_is_reported(module, monkeypatch):
    from gluesync_scheduler.services import run_events
    calls = []
    monkeypatch.setattr(run_events, "report_missed_fire", lambda job_id, due: calls.append((job_id, due)))
    due = datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
    module.SchedulerService._on_job_missed(SimpleNamespace(job_id="job_9", scheduled_run_time=due))
    module.SchedulerService._on_job_missed(SimpleNamespace(job_id="other", scheduled_run_time=due))
    assert calls == [(9, due)]


def test_a_job_run_counts_as_in_progress(module, chronos, monkeypatch):
    """The shutdown keeps the Core Hub connection for as long as a run needs it."""
    during = []

    class FakeJobService:
        def __init__(self, db):
            pass

        def run_job(self, job_id, due):
            during.append(runs_in_progress.runs_in_progress())
            return {"success": True, "message": "done"}

    monkeypatch.setattr(job_service, "JobService", FakeJobService)
    module.SchedulerService.get_instance()._execute_job(1, "job")
    assert during == [1]
    assert runs_in_progress.runs_in_progress() == 0


# ---------------------------------------------------------------------------
# What a scheduled run leaves behind
# ---------------------------------------------------------------------------

def run_with_result(chronos, monkeypatch, tmp_path, success, message):
    """Run a job through the scheduler with this outcome; returns its id and what its two logs hold."""
    monkeypatch.setenv("CRON_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(job_service.JobService, "_execute_job_logic", lambda *args, **kwargs: (success, message, {}))
    job_id = chronos.add_job("job", minutes_ago(10))
    chronos.start()
    assert chronos.module.SchedulerService.get_instance()._execute_job(job_id, "job") is True

    def log(name):
        path = tmp_path / name
        return path.read_text() if path.exists() else ""
    return job_id, log(f"job_{job_id}.log"), log(f"job_{job_id}.error.log")


@pytest.mark.parametrize("fire_once", [False, True])
async def test_successful_run_is_logged_and_fire_once_disables_the_job(chronos, monkeypatch, tmp_path, fire_once):
    monkeypatch.setenv("FIRE_ONCE", str(fire_once))
    job_id, log, error_log = run_with_result(chronos, monkeypatch, tmp_path, True, "done")
    scheduler = chronos.module.SchedulerService.get_instance().scheduler
    assert "Job execution succeeded" in log
    assert "Message: done" in log
    assert error_log == ""
    assert chronos.job(job_id).enabled is not fire_once
    assert (scheduler.get_job(f"job_{job_id}") is None) is fire_once
    assert ("Job disabled due to FIRE_ONCE setting" in log) is fire_once


@pytest.mark.parametrize("message", ["Failed to connect", "Core Hub answered HTTP 409"])
async def test_failed_run_is_logged_and_does_not_raise(chronos, monkeypatch, tmp_path, message):
    job_id, log, error_log = run_with_result(chronos, monkeypatch, tmp_path, False, message)
    assert "Job execution failed" in log
    assert f"Error in job {job_id}: {message}" in error_log
    assert chronos.job(job_id).enabled


@pytest.mark.parametrize("last_error_time", [None, timedelta(hours=2)])
async def test_failure_without_a_recent_error_on_the_job_raises(chronos, monkeypatch, tmp_path, last_error_time):
    monkeypatch.setenv("CRON_LOG_DIR", str(tmp_path))
    when = last_error_time and datetime.now(UTC) - last_error_time
    job_id = chronos.add_job("job", minutes_ago(10), last_error_message="old", last_run_error_time=when)
    monkeypatch.setattr(job_service.JobService, "run_job", lambda *args, **kwargs: {"success": False, "message": "no"})
    service = chronos.module.SchedulerService.get_instance()
    with pytest.raises(RuntimeError, match=f"Error in job {job_id}: no"):
        service._execute_job(job_id, "job")


# ---------------------------------------------------------------------------
# A stop during the catch-up: the replays that did not start wait for the next start
# ---------------------------------------------------------------------------

def minutes_ago(minutes):
    """A whole minute (a cron fire time) of the recent past; the scheduler runs on the real clock."""
    return datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=minutes)


class Chronos:
    """The startup, catch-up and shutdown steps of the app on a real database, with a fake Core Hub."""

    def __init__(self, module, session_factory):
        self.module = module
        self.session_factory = session_factory
        self.runs = []  # the jobs whose command reached Core Hub
        self.failing_job = None
        self.blocked_job = None  # the first run of this job lasts until release is set
        self.started = threading.Event()
        self.release = threading.Event()

    def add_job(self, name, fire, task_type=TaskType.PIPELINE_ENTER_MAINTENANCE, **columns):
        with self.session_factory() as db:
            columns = {"cron_expression": f"{fire.minute} {fire.hour} * * *", "timezone_name": "UTC", **columns}
            job = ScheduledJob(
                name=name, task_type=task_type, pipeline_id="p1", command="pending", cron_job_identifier=name,
                next_run=fire, **columns)
            db.add(job)
            db.commit()
            return job.id

    def execute(self, _job_service, job, manual=False, fired_at=None):
        self.runs.append(job.name)
        if job.name == self.blocked_job and not self.started.is_set():
            self.started.set()
            assert self.release.wait(10)
        if job.name == self.failing_job:
            return False, "Failed to connect", {}
        return True, "done", {}

    def job(self, job_id):
        with self.session_factory() as db:
            return db.get(ScheduledJob, job_id)

    def start(self):
        """Load the jobs as a start does; returns the replays it planned."""
        return app_module._load_existing_jobs()

    async def replay(self, plan):
        await self.module.SchedulerService.get_instance().run_missed(plan)

    async def stop_during_replay_of(self, name, plan):
        """Stop while the replay of this job is in progress; its run still ends, as in a real stop."""
        loop = asyncio.get_running_loop()
        executor = ThreadPoolExecutor()
        loop.set_default_executor(executor)
        self.blocked_job = name
        catchup = asyncio.create_task(self.replay(plan))
        assert await asyncio.to_thread(self.started.wait, 10)
        catchup.cancel()
        self.release.set()
        await asyncio.wait({catchup})
        executor.shutdown(wait=True)  # asyncio.run waits for the threads in progress as well
        loop.set_default_executor(ThreadPoolExecutor())
        self.blocked_job = None


@pytest.fixture
def chronos(module, tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr(database, "SessionLocal", session_factory)
    monkeypatch.setattr(app_module, "plan_missed_runs", module.plan_missed_runs)
    monkeypatch.setattr(app_module, "scheduler_service", module.SchedulerService.get_instance())
    monkeypatch.setattr(job_service, "scheduler_service", module.SchedulerService.get_instance())
    monkeypatch.setattr(chain_execution_service, "execute_chain", AsyncMock())
    catch_up_ended.clear()  # as before the first job load
    fake = Chronos(module, session_factory)
    monkeypatch.setattr(job_service.JobService, "_execute_job_logic",
                        lambda service, job, **kwargs: fake.execute(service, job, **kwargs))
    yield fake
    module.SchedulerService.get_instance().scheduler.remove_all_jobs()
    module.SchedulerService.get_instance()._scheduled_since.clear()  # the ids start again in the next test
    engine.dispose()


async def test_replay_not_started_at_a_stop_runs_at_the_next_start(chronos):
    chronos.add_job("enter", minutes_ago(10))
    exit_fire = minutes_ago(5)
    exit_id = chronos.add_job("exit", exit_fire, TaskType.PIPELINE_EXIT_MAINTENANCE)

    await chronos.stop_during_replay_of("enter", chronos.start())
    assert chronos.runs == ["enter"]

    plan = chronos.start()
    assert [(run.job_id, run.fire_time) for run in plan] == [(exit_id, exit_fire)]
    await chronos.replay(plan)
    assert chronos.runs == ["enter", "exit"]
    assert chronos.start() == [], "nothing is left to replay"


async def test_replays_wait_for_the_next_start_once_a_stop_has_begun(module, chronos, monkeypatch):
    """Uvicorn closes the port of Chronos before the shutdown event cancels the catch-up."""
    chronos.add_job("enter", minutes_ago(10))
    chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    monkeypatch.setattr(module, "is_stopping", lambda: "enter" in chronos.runs)  # during the first replay

    await chronos.replay(chronos.start())
    assert chronos.runs == ["enter"]

    monkeypatch.setattr(module, "is_stopping", lambda: False)
    await chronos.replay(chronos.start())
    assert chronos.runs == ["enter", "exit"]


async def test_waiting_replay_does_not_show_in_the_api(chronos):
    fire = minutes_ago(5)
    job_id = chronos.add_job("job", fire)
    chronos.start()

    assert chronos.job(job_id).missed_run_at.replace(tzinfo=UTC) == fire
    with chronos.session_factory() as db:
        shown = job_service.JobService(db).get_job(job_id).model_dump(mode="json")
    assert datetime.fromisoformat(shown["next_run"]) == fire + timedelta(days=1)
    assert "missed_run_at" not in shown


async def test_miss_survives_starts_that_end_before_its_replay(chronos):
    fire = minutes_ago(5)
    job_id = chronos.add_job("job", fire)
    for _ in range(3):
        assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


async def test_replay_that_raises_is_not_repeated(chronos, monkeypatch):
    job_id = chronos.add_job("job", minutes_ago(5))
    plan = chronos.start()

    def fail(service, job, **kwargs):
        raise RuntimeError("boom")  # rolls back last_run

    monkeypatch.setattr(job_service.JobService, "_execute_job_logic", fail)
    await chronos.replay(plan)

    assert chronos.job(job_id).last_run is None
    assert chronos.start() == []


async def test_replay_killed_once_it_is_recorded_is_not_repeated(module, chronos, monkeypatch):
    """The commit of the outcome clears the miss as well, so no kill comes between the two."""
    job_id = chronos.add_job("job", minutes_ago(5))
    monkeypatch.setattr(module.SchedulerService, "_forget_missed_run", lambda self, run: None)
    await chronos.replay(chronos.start())

    assert chronos.job(job_id).missed_run_at is None
    assert chronos.start() == []


@pytest.mark.parametrize("older, newer", [
    (TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE),
    (TaskType.PIPELINE_STOP, TaskType.PIPELINE_START),
])
@pytest.mark.parametrize("fails, runs", [
    (False, ["newer", "newer"]),
    (True, ["newer", "older", "newer"]),
])
async def test_a_run_by_hand_does_not_leave_only_the_older_replay(chronos, older, newer, fails, runs):
    """Else the pipeline ends in maintenance, or stopped."""
    chronos.add_job("older", minutes_ago(10), older)
    newer_id = chronos.add_job("newer", minutes_ago(5), newer)
    chronos.start()
    chronos.failing_job = "newer" if fails else None
    with chronos.session_factory() as db:
        job_service.JobService(db).run_job(newer_id, manual=True)
    chronos.failing_job = None
    # Chronos stops before the replays

    await chronos.replay(chronos.start())
    assert chronos.runs == runs
    assert chronos.start() == []


@pytest.mark.parametrize("case, waits", [
    ("due now", False),
    ("missed as well", False),
    ("fails", True),
    ("another pipeline", True),
])
async def test_an_exit_on_schedule_drops_the_older_waiting_enter(module, chronos, case, waits):
    """Else the next start puts the pipeline back in maintenance until the next exit."""
    enter_id = chronos.add_job("enter", minutes_ago(10))
    exit_fire = minutes_ago(5) if case == "missed as well" else datetime.now(UTC) + timedelta(hours=1)
    exit_id = chronos.add_job("exit", exit_fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    if case == "another pipeline":
        with chronos.session_factory() as db:
            db.get(ScheduledJob, exit_id).pipeline_id = "p2"
            db.commit()
    if case == "fails":
        chronos.failing_job = "exit"
    chronos.start()
    module.SchedulerService.get_instance()._execute_job(exit_id, "exit")
    # Chronos stops before the replays

    assert [run.job_id for run in chronos.start()] == ([enter_id] if waits else [])


@pytest.mark.parametrize("rescheduled", [False, True])
async def test_the_replay_of_an_exit_keeps_the_later_enter(chronos, rescheduled):
    exit_id = chronos.add_job("exit", minutes_ago(10), TaskType.PIPELINE_EXIT_MAINTENANCE)
    enter_id = chronos.add_job("enter", minutes_ago(5))
    plan = chronos.start()
    execute = chronos.execute

    def reschedule_then_execute(*args, **kwargs):  # clears the missed_run_at of the exit, whose replay has begun
        with chronos.session_factory() as db:
            job_service.JobService(db).update_job(exit_id, JobUpdate(cron_expression="0 0 1 1 *"))
        return execute(*args, **kwargs)

    if rescheduled:
        chronos.execute = reschedule_then_execute
    await chronos.stop_during_replay_of("exit", plan)
    assert [run.job_id for run in chronos.start()] == [enter_id]


@pytest.mark.parametrize("older, newer", [
    (TaskType.PIPELINE_EXIT_MAINTENANCE, TaskType.PIPELINE_ENTER_MAINTENANCE),
    (TaskType.PIPELINE_START, TaskType.PIPELINE_STOP),
])
@pytest.mark.parametrize("missed_as_well", [False, True])
@pytest.mark.parametrize("manual", [False, True])
async def test_an_older_waiting_exit_does_not_undo_an_enter(module, chronos, older, newer, missed_as_well, manual):
    older_id = chronos.add_job("older", minutes_ago(10), older)
    newer_id = chronos.add_job("newer", minutes_ago(5) if missed_as_well else datetime.now(UTC) + timedelta(hours=1), newer)
    chronos.start()
    if manual:
        with chronos.session_factory() as db:
            job_service.JobService(db).run_job(newer_id, manual=True)
    else:
        module.SchedulerService.get_instance()._execute_job(newer_id, "newer")
    assert older_id not in [run.job_id for run in chronos.start()]


async def test_a_scheduled_run_that_fails_keeps_the_waiting_replays(module, chronos):
    enter_id = chronos.add_job("enter", minutes_ago(10))
    exit_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.start()
    chronos.failing_job = "exit"
    module.SchedulerService.get_instance()._execute_job(exit_id, "exit")
    assert [run.job_id for run in chronos.start()] == [enter_id, exit_id]


async def test_a_scheduled_run_in_progress_at_the_job_load_is_not_replayed(module, chronos):
    """The run has read its job before the load stores the miss."""
    job_id = chronos.add_job("job", minutes_ago(5))
    chronos.blocked_job = "job"
    run = threading.Thread(target=module.SchedulerService.get_instance()._execute_job, args=(job_id, "job"))
    run.start()
    try:
        assert chronos.started.wait(10)
        chronos.start()
    finally:
        chronos.release.set()
        run.join(10)
    assert chronos.job(job_id).missed_run_at is None
    assert chronos.start() == []


async def test_a_replay_that_fails_is_not_repeated(module, chronos, monkeypatch):
    chronos.add_job("job", minutes_ago(5))
    chronos.failing_job = "job"
    monkeypatch.setattr(module.SchedulerService, "_forget_missed_run", lambda self, run: None)
    await chronos.replay(chronos.start())
    assert chronos.start() == []


async def test_an_exit_on_schedule_drops_an_enter_due_after_its_own_miss(module, chronos):
    exit_id = chronos.add_job("exit", minutes_ago(10), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.add_job("enter", minutes_ago(5))
    chronos.start()
    module.SchedulerService.get_instance()._execute_job(exit_id, "exit")
    assert chronos.start() == []


@pytest.mark.parametrize("stop, start, stop_ids, start_ids, waits", [
    (TaskType.PIPELINE_STOP, TaskType.PIPELINE_START, {}, {"entity_ids": "[]"}, False),
    (TaskType.PIPELINE_STOP, TaskType.PIPELINE_START, {}, {"entity_ids": '["e1"]'}, True),
    (TaskType.ENTITY_STOP, TaskType.ENTITY_START, {"entity_ids": '["e1", "e2"]'}, {"entity_ids": '["e2", "e1"]'}, False),
    (TaskType.ENTITY_STOP, TaskType.ENTITY_START, {"entity_ids": '["e1", "e2"]'}, {"entity_ids": '["e1"]'}, True),
    (TaskType.GROUP_STOP, TaskType.GROUP_START, {"group_ids": '["g1"]'}, {"group_ids": '["g1"]'}, False),
    (TaskType.GROUP_STOP, TaskType.GROUP_START, {"group_ids": '["g1"]'}, {"group_ids": '["g2"]'}, True),
])
async def test_a_start_drops_the_older_waiting_stop_of_the_same_target(
        module, chronos, caplog, stop, start, stop_ids, start_ids, waits):
    stop_id = chronos.add_job("the stop", minutes_ago(10), stop, **stop_ids)
    start_id = chronos.add_job("the start", datetime.now(UTC) + timedelta(hours=1), start, **start_ids)
    chronos.start()
    module.SchedulerService.get_instance()._execute_job(start_id, "the start")
    assert ("'the stop' is not replayed" in caplog.text) != waits
    assert [run.job_id for run in chronos.start()] == ([stop_id] if waits else [])


async def test_a_later_scheduled_run_drops_the_waiting_replay(module, chronos):
    job_id = chronos.add_job("job", minutes_ago(5))
    chronos.start()
    module.SchedulerService.get_instance()._execute_job(job_id, "job")
    assert chronos.job(job_id).missed_run_at is None
    assert chronos.start() == []


@pytest.mark.parametrize("change", ["toggle", "update"])
async def test_disabling_a_job_drops_its_waiting_replay(chronos, change):
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.start()
    with chronos.session_factory() as db:
        service = job_service.JobService(db)
        if change == "toggle":
            service.toggle_job_status(job_id, False)
        else:
            service.update_job(job_id, JobUpdate(enabled=False))
    assert chronos.job(job_id).missed_run_at is None


@pytest.mark.parametrize("change, kept", [
    ({"cron_expression": "0 0 1 1 *"}, False),
    ({"timezone_name": "Asia/Tokyo"}, False),
    ({"day_or": False}, False),
    ({"name": "renamed"}, True),
    ("same schedule", True),  # a form that sends every field
    ("same schedule, global timezone", True),
])
async def test_a_new_schedule_drops_the_waiting_replay(chronos, monkeypatch, change, kept):
    monkeypatch.setattr(job_service.JobService, "_get_configured_timezone", lambda self: "UTC")
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.start()
    with chronos.session_factory() as db:
        if isinstance(change, str):
            job = db.get(ScheduledJob, job_id)
            if "global timezone" in change:
                job.timezone_name = None
                db.commit()
            change = {"cron_expression": job.cron_expression, "timezone_name": job.timezone_name}
        job_service.JobService(db).update_job(job_id, JobUpdate(**change))
    assert (chronos.job(job_id).missed_run_at is not None) == kept
    assert [run.job_id for run in chronos.start()] == ([job_id] if kept else [])


@pytest.mark.parametrize("change, runs", [
    ("exit by hand", ["first", "exit"]),
    ("exit on schedule", ["first", "exit"]),
    ("disabled", ["first"]),
    ("disabled by Chronos", ["first"]),
    ("rescheduled", ["first"]),
    ("deleted", ["first"]),
    ("renamed", ["first", "second"]),
])
async def test_replay_dropped_while_it_is_queued_does_not_run(module, chronos, monkeypatch, change, runs):
    """The catch-up is a list made at the start: a replay in it can become pointless before its turn."""
    first_id = chronos.add_job("first", minutes_ago(10))
    second_id = chronos.add_job("second", minutes_ago(5))
    exit_id = chronos.add_job("exit", datetime.now(UTC) + timedelta(hours=1), TaskType.PIPELINE_EXIT_MAINTENANCE)
    service = module.SchedulerService.get_instance()
    execute = service._execute_job

    def execute_then_change(job_id, job_name, due=None):
        ran = execute(job_id, job_name, due=due)
        if job_id == first_id:
            with chronos.session_factory() as db:
                jobs = job_service.JobService(db)
                if change == "exit by hand":
                    jobs.run_job(exit_id, manual=True)
                elif change == "exit on schedule":
                    execute(exit_id, "exit")
                elif change == "disabled":
                    jobs.toggle_job_status(second_id, False)
                elif change == "disabled by Chronos":  # as visualize_refresh does: the missed_run_at stays
                    db.get(ScheduledJob, second_id).enabled = False
                    db.commit()
                elif change == "rescheduled":
                    jobs.update_job(second_id, JobUpdate(cron_expression="0 0 1 1 *"))
                elif change == "deleted":
                    jobs.delete_job(second_id)
                else:
                    jobs.update_job(second_id, JobUpdate(name="second"))
        return ran

    monkeypatch.setattr(service, "_execute_job", execute_then_change)
    replayed = MagicMock()
    monkeypatch.setattr(module.chronos_metrics, "record_missed_run_replayed", replayed)
    await chronos.replay(chronos.start())
    assert chronos.runs == runs
    assert replayed.call_count == 1 + ("second" in runs)
    assert chronos.start() == []


# ---------------------------------------------------------------------------
# A job edited before its miss is planned, or while the catch-up is running
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("change", [
    {"cron_expression": "same", "timezone_name": "UTC", "enabled": True},  # a form that sends every field
    {"cron_expression": "same"},
    {"timezone_name": None},
    {"schedule": "same"},
], ids=["form", "cron", "global timezone", "schedule"])
async def test_saving_the_same_schedule_before_the_job_load_keeps_the_miss(chronos, monkeypatch, change):
    """Core Hub is not reachable yet: the API answers, but no start has planned the miss."""
    monkeypatch.setattr(job_service.JobService, "_get_configured_timezone", lambda self: "UTC")
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    same = {
        "cron_expression": f"{fire.minute} {fire.hour} * * *",
        "schedule": {"minute": fire.minute, "hour": fire.hour, "days_of_week": []},
    }
    change = {field: same[field] if value == "same" else value for field, value in change.items()}
    with chronos.session_factory() as db:
        job_service.JobService(db).update_job(job_id, JobUpdate(**change))

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


@pytest.mark.parametrize("loaded", [False, True])
@pytest.mark.parametrize("day", ["*", "1-31"])
async def test_an_every_day_job_saved_with_the_days_the_api_returned(chronos, loaded, day):
    """The UI sends back schedule_days, all seven for a *; croniter reads them as *, whatever the day of the month."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = f"{fire.minute} {fire.hour} {day} * *"
        db.commit()
        if loaded:
            chronos.start()
        jobs = job_service.JobService(db)
        days = jobs.get_jobs()[0][0].schedule_days
        assert len(days) == 7
        change = {"schedule": {"minute": fire.minute, "hour": fire.hour, "days_of_week": days}}
        if day != "*":
            change = {"cron_expression": f"{fire.minute} {fire.hour} {day} * 0,1,2,3,4,5,6"}
        jobs.update_job(job_id, JobUpdate(name="renamed", timezone_name="UTC", **change))

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


async def test_toggling_on_an_enabled_job_before_the_job_load_keeps_the_miss(chronos):
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        job_service.JobService(db).toggle_job_status(job_id, True)

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


# ---------------------------------------------------------------------------
# A run before the job load: next_run is then the only evidence of the runs missed since the previous start
# ---------------------------------------------------------------------------

def run_by_hand(chronos, job_id):
    with chronos.session_factory() as db:
        job_service.JobService(db).run_job(job_id, manual=True)


def run_with_the_job_runner(chronos, job_id):
    """What that process stores."""
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).last_run = datetime.now(UTC)
        db.commit()


def add_job_scheduled_before_the_load(chronos, *fires, since=5):
    """An exit that an edit with the same schedule has put in the scheduler, since minutes ago; next_run is the
    first of its fires, which may be older than that."""
    job_id = chronos.add_job("exit", fires[0], TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = f"{','.join(str(fire.minute) for fire in fires)} * * * *"
        db.commit()
        job_service.JobService(db).toggle_job_status(job_id, True)
    chronos.module.SchedulerService.get_instance()._scheduled_since[job_id] = minutes_ago(since)
    return job_id


@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.parametrize("starts", [1, 2])
async def test_a_run_by_hand_before_the_job_load_keeps_the_miss(chronos, fails, starts):
    """Also when Chronos stops before that load, once or more."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.failing_job = "exit" if fails else None
    for _ in range(starts):
        run_by_hand(chronos, job_id)
    chronos.failing_job = None

    plan = chronos.start()
    assert [(run.job_id, run.fire_time) for run in plan] == [(job_id, fire)]
    await chronos.replay(plan)
    assert chronos.runs == ["exit"] * (starts + 1)
    assert chronos.start() == []


@pytest.mark.parametrize("fails", [False, True])
async def test_an_exit_by_hand_before_the_job_load_does_not_leave_only_the_enter(chronos, fails):
    """Both were missed: with the replay of the enter alone the pipeline ends in maintenance."""
    chronos.add_job("enter", minutes_ago(10))
    exit_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.failing_job = "exit" if fails else None
    run_by_hand(chronos, exit_id)
    chronos.failing_job = None

    await chronos.replay(chronos.start())
    assert chronos.runs[-1] == "exit"


async def test_a_run_by_hand_does_not_revive_a_fire_that_ran_on_schedule(chronos):
    """Chronos was killed after the scheduled run was recorded and before its next_run was."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE, last_run=fire + timedelta(seconds=1))
    run_by_hand(chronos, job_id)
    assert chronos.start() == []


async def test_a_run_by_hand_of_a_disabled_job_keeps_no_miss(chronos):
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE, enabled=False)
    run_by_hand(chronos, job_id)
    assert chronos.job(job_id).missed_run_at is None


async def test_a_run_by_hand_is_recorded_when_the_cron_cannot_be_read(chronos):
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = "0 9 * * 5#2"
        db.commit()
    run_by_hand(chronos, job_id)
    assert chronos.job(job_id).last_successful_run is not None


@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.parametrize("by_hand", [None, "before", "beside"])
async def test_a_scheduled_run_before_the_job_load_keeps_the_older_miss_only_when_it_fails(
        module, chronos, fails, by_hand):
    older = minutes_ago(10)
    job_id = add_job_scheduled_before_the_load(chronos, older, minutes_ago(1))
    if by_hand == "before":
        run_by_hand(chronos, job_id)
    chronos.blocked_job = "exit"
    run = threading.Thread(target=module.SchedulerService.get_instance()._execute_job, args=(job_id, "exit"))
    run.start()
    try:
        assert chronos.started.wait(10)
        chronos.blocked_job = None
        if by_hand == "beside":
            run_by_hand(chronos, job_id)
        chronos.failing_job = "exit" if fails else None
    finally:
        chronos.release.set()
        run.join(10)

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == ([(job_id, older)] if fails else [])


@pytest.mark.parametrize("exit_ran", [None, "by hand", "on schedule"])
async def test_an_enter_by_hand_before_the_job_load_drops_the_miss_of_an_exit(module, chronos, exit_ran):
    """When the exit ran without success, its miss is in missed_run_at, and not only in next_run."""
    exit_id = add_job_scheduled_before_the_load(chronos, minutes_ago(10), minutes_ago(1))
    enter_id = chronos.add_job("enter", datetime.now(UTC) + timedelta(hours=1))
    chronos.failing_job = "exit"
    if exit_ran == "by hand":
        run_by_hand(chronos, exit_id)
    elif exit_ran == "on schedule":
        module.SchedulerService.get_instance()._execute_job(exit_id, "exit")
    run_by_hand(chronos, enter_id)
    assert chronos.start() == []


@pytest.mark.parametrize("undone", [None, True])
async def test_a_run_before_the_job_load_keeps_a_miss_instead_of_an_older_run_to_send_again(chronos, undone):
    """The miss is one, and not a run that succeeded: it is replayed, and reported missed."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("redo", fire, TaskType.PIPELINE_REDO, missed_run_at=minutes_ago(20),
                             missed_run_succeeded=True, missed_run_undone=undone)
    chronos.failing_job = "redo"
    run_by_hand(chronos, job_id)
    assert [(run.job_id, run.fire_time, run.sent_again) for run in chronos.start()] == [(job_id, fire, False)]


async def test_a_scheduled_run_that_ends_last_leaves_a_later_run_by_hand_to_be_sent_again(chronos):
    """The run by hand is the latest action, and the stop was due after the scheduled run had begun."""
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    async with run_in_progress(chronos, "redo", run_on_schedule, redo_id):
        chronos.blocked_job = None
        chronos.add_job("stop", datetime.now(UTC), TaskType.PIPELINE_STOP, missed_run_at=datetime.now(UTC))
        run_by_hand(chronos, redo_id)
    await chronos.replay(chronos.start())
    assert chronos.runs == ["redo", "redo", "stop", "redo"]
    assert chronos.start() == []


@pytest.mark.parametrize("stop_missed", [10, 3], ids=["older", "later"])
async def test_a_run_by_hand_before_the_job_load_is_the_last_after_a_missed_stop(chronos, stop_missed):
    """Its own miss is replayed after an older stop. After a later one the run itself is sent again, and no more."""
    chronos.add_job("stop", minutes_ago(stop_missed), TaskType.PIPELINE_STOP)
    redo_id = chronos.add_job("redo", minutes_ago(5), TaskType.PIPELINE_REDO)
    run_by_hand(chronos, redo_id)
    await chronos.replay(chronos.start())
    assert chronos.runs == ["redo", "stop", "redo"]
    assert chronos.start() == []


@pytest.mark.parametrize("fires", [(1,), (2, 1)], ids=["its own", "one skipped during the run"])
@pytest.mark.parametrize("by_hand", [False, True])
async def test_a_failed_scheduled_run_leaves_no_fire_of_the_scheduler_as_a_miss(module, chronos, fires, by_hand):
    job_id = add_job_scheduled_before_the_load(chronos, *(minutes_ago(fire) for fire in fires))
    if by_hand:
        run_by_hand(chronos, job_id)
    chronos.failing_job = "exit"
    module.SchedulerService.get_instance()._execute_job(job_id, "exit")
    assert chronos.start() == []


async def test_scheduling_a_job_again_does_not_make_its_failed_fire_a_miss(module, chronos):
    """The first time counts: the job load schedules it again, here without storing the new next_run."""
    job_id = add_job_scheduled_before_the_load(chronos, minutes_ago(1))
    module.SchedulerService.get_instance().create_job(chronos.job(job_id))
    chronos.failing_job = "exit"
    module.SchedulerService.get_instance()._execute_job(job_id, "exit")
    assert chronos.start() == []


async def test_a_fire_due_while_the_job_is_loaded_is_not_a_miss_to_keep(module, chronos):
    """The load schedules the fires after the time it planned with: one that came due since is not missed."""
    job_id = chronos.add_job("exit", minutes_ago(1), TaskType.PIPELINE_EXIT_MAINTENANCE)
    service = module.SchedulerService.get_instance()
    job = chronos.job(job_id)
    service.create_job(job, after=minutes_ago(3))
    assert service.miss_to_keep(job, datetime.now(UTC), job.next_run, None) is None


@pytest.mark.parametrize("by_hand_first", [True, False])
async def test_a_job_runner_run_before_the_job_load_drops_only_a_miss_not_kept_yet(chronos, by_hand_first):
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    if by_hand_first:
        run_by_hand(chronos, job_id)
    run_with_the_job_runner(chronos, job_id)
    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)] * by_hand_first


async def test_a_run_by_hand_does_not_store_a_miss_the_job_runner_has_run_meanwhile(module, chronos, monkeypatch):
    """The run by hand has read the job, and has not stored its outcome yet."""
    job_id = add_job_scheduled_before_the_load(chronos, minutes_ago(10), minutes_ago(1))
    service = module.SchedulerService.get_instance()
    miss_to_keep = service.miss_to_keep

    def run_then_answer(*args):
        with chronos.session_factory() as db:
            db.get(ScheduledJob, job_id).last_run = datetime.now(UTC)
            db.commit()
        return miss_to_keep(*args)

    monkeypatch.setattr(service, "miss_to_keep", run_then_answer)
    run_by_hand(chronos, job_id)
    assert chronos.job(job_id).missed_run_at is None


@pytest.mark.parametrize("fold", [0, 1])
async def test_a_run_by_hand_keeps_a_miss_in_the_repeated_hour(module, chronos, fold):
    """2026-10-25 in Rome: 02:15 and 02:30 come twice. The older one was missed, before the job was scheduled."""
    fire = datetime(2026, 10, 25, fold, 15, tzinfo=UTC)
    job = make_job(cron="*/15 * * * *", tz="Europe/Rome")
    service = module.SchedulerService.get_instance()
    service._scheduled_since[job.id] = fire + timedelta(minutes=5)
    kept = service.miss_to_keep(job, fire + timedelta(minutes=16), fire, fire - timedelta(minutes=15))
    assert kept.astimezone(UTC) == fire


async def test_a_run_by_hand_keeps_a_miss_of_another_time_zone(chronos):
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    in_tokyo = fire.astimezone(get_zone("Asia/Tokyo"))
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        job.timezone_name, job.cron_expression = "Asia/Tokyo", f"{in_tokyo.minute} {in_tokyo.hour} * * *"
        db.commit()
    run_by_hand(chronos, job_id)
    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


@pytest.mark.parametrize("change", ["toggle", "update"])
@pytest.mark.parametrize("timezone_name", ["Europe/Rome", None])
async def test_a_job_enabled_again_does_not_replay_its_disabled_period(chronos, change, timezone_name):
    fire = minutes_ago(5) - timedelta(days=30)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE, enabled=False, missed_run_at=fire)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).timezone_name = timezone_name
        db.commit()
        service = job_service.JobService(db)
        if change == "toggle":
            service.toggle_job_status(job_id, True)
        else:
            service.update_job(job_id, JobUpdate(enabled=True))

    job = chronos.job(job_id)
    assert job.next_run.replace(tzinfo=UTC) > datetime.now(UTC)
    assert job.timezone_name == timezone_name
    assert chronos.start() == []


@pytest.mark.parametrize("stored, saved", [
    ({"timezone_name": "europe/rome"}, {"timezone_name": "Europe/Rome"}),
    ({"cron_expression": "{m} {h} * * 1,2,3,4,5,6,0"},
     {"cron_expression": "{m} {h} * * 0,1,2,3,4,5,6", "timezone_name": "Europe/Rome"}),
], ids=["timezone", "cron"])
async def test_saving_another_spelling_of_the_schedule_keeps_the_miss(chronos, stored, saved):
    fire = minutes_ago(5)
    local = fire.astimezone(get_zone("Europe/Rome"))

    def spelled(fields):
        return {name: value.format(m=local.minute, h=local.hour) for name, value in fields.items()}

    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        stored = {"cron_expression": "{m} {h} * * *", "timezone_name": "Europe/Rome", **stored}
        for name, value in spelled(stored).items():
            setattr(job, name, value)
        db.commit()
        job_service.JobService(db).update_job(job_id, JobUpdate(**spelled(saved)))

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


@pytest.mark.parametrize("enabled", [True, False], ids=["save", "enable"])
async def test_next_run_of_a_job_without_a_timezone_is_when_it_fires(module, chronos, monkeypatch, enabled):
    """The scheduler fires it in the zone of the environment, a save moves it to the timezone setting."""
    monkeypatch.setenv("TZ", "UTC")
    monkeypatch.setattr(job_service.JobService, "_get_configured_timezone", lambda self: "Asia/Tokyo")
    service = module.SchedulerService.get_instance()
    monkeypatch.setattr(job_service, "scheduler_service", service)
    fire = minutes_ago(-120)
    job_id = chronos.add_job("job", fire, enabled=enabled)
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        job.timezone_name = None
        db.commit()
        if enabled:
            job_service.JobService(db).update_job(job_id, JobUpdate(cron_expression=job.cron_expression))
        else:
            job_service.JobService(db).toggle_job_status(job_id, True)

    fires_at = service.scheduler.get_job(f"job_{job_id}").next_run_time
    assert chronos.job(job_id).next_run.replace(tzinfo=UTC) == fires_at.astimezone(UTC)


@pytest.mark.parametrize("last, replayed", [(1, True), (2, False)], ids=["the same days", "one day more"])
async def test_a_weekday_range_saved_as_a_list_keeps_its_missed_run(chronos, last, replayed):
    fire = minutes_ago(5)
    first = int(fire.strftime("%w"))
    job_id = chronos.add_job("job", fire)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = f"{fire.minute} {fire.hour} * * {first}-{first + 1}"
        db.commit()
        days = ",".join(str((first + offset) % 7) for offset in range(last + 1))
        job_service.JobService(db).update_job(job_id, JobUpdate(
            cron_expression=f"{fire.minute} {fire.hour} * * {days}", timezone_name="UTC"))

    assert bool(chronos.start()) == replayed


async def test_enabling_forgets_old_fires_of_a_cron_only_the_scheduler_reads(module, chronos, monkeypatch):
    service = module.SchedulerService.get_instance()
    monkeypatch.setattr(job_service, "scheduler_service", service)
    fire = minutes_ago(5) - timedelta(days=60)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE, enabled=False)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = f"{fire.minute} {fire.hour} last * *"
        db.commit()
        job_service.JobService(db).toggle_job_status(job_id, True)
    assert chronos.job(job_id).next_run.replace(tzinfo=UTC) == service.next_fire_time(job_id)
    assert chronos.start() == []


@pytest.mark.parametrize("change", [{"cron_expression": "0 9 * * *", "timezone_name": "UTC"}, {"name": "renamed"}],
                         ids=["same schedule", "rename"])
async def test_saving_a_disabled_job_moves_an_old_next_run(chronos, change):
    job_id = chronos.add_job("job", minutes_ago(5) - timedelta(days=30), enabled=False)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).cron_expression = "0 9 * * *"
        db.commit()
        job_service.JobService(db).update_job(job_id, JobUpdate(enabled=False, **change))
    assert chronos.job(job_id).next_run.replace(tzinfo=UTC) > datetime.now(UTC)


@pytest.mark.parametrize("written, corrected", [("fri1", "fri"), ("fri#l", "fri"), ("mon/0", "mon"), ("mon#22", "mon")])
async def test_correcting_a_weekday_croniter_cannot_read_makes_a_new_schedule(
        module, chronos, monkeypatch, written, corrected):
    """Beside a day of the month: the two are OR-ed only when croniter can read them."""
    service = module.SchedulerService.get_instance()
    monkeypatch.setattr(job_service, "scheduler_service", service)
    now = datetime.now(UTC)
    job_id = chronos.add_job("job", now)
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        job.cron_expression = f"0 9 15 * {written}"
        job.next_run = module._trigger_for_job(job)[0].get_next_fire_time(None, now)
        db.commit()
        job_service.JobService(db).update_job(
            job_id, JobUpdate(cron_expression=f"0 9 15 * {corrected}", timezone_name="UTC"))
    assert chronos.job(job_id).next_run.replace(tzinfo=UTC) == service.next_fire_time(job_id)


@pytest.mark.parametrize("change", ["create", "toggle", "update", "reschedule"])
async def test_the_first_fire_after_an_edit_is_seen_when_missed(module, chronos, monkeypatch, change):
    """The next_run stored is that of the scheduler, also when croniter gives a later one."""
    service = module.SchedulerService.get_instance()
    monkeypatch.setattr(job_service, "scheduler_service", service)
    monkeypatch.setattr(job_service, "next_cron_fire", lambda *_, **__: minutes_ago(-90 * 24 * 60))
    fire = minutes_ago(5)
    cron = f"{fire.minute} {fire.hour} 1-28 * *"
    job_id = chronos.add_job("job", fire, enabled=change == "reschedule")
    with chronos.session_factory() as db:
        edited = job_service.JobService(db)
        if change == "create":
            job_id = edited.create_job(JobCreate(
                name="new", task_type=TaskType.PIPELINE_START, pipeline_id="p1", cron_expression=cron,
                timezone_name="UTC")).id
        elif change == "reschedule":
            edited.update_job(job_id, JobUpdate(cron_expression=cron, timezone_name="UTC"))
        else:
            db.get(ScheduledJob, job_id).cron_expression = cron
            db.commit()
            if change == "toggle":
                edited.toggle_job_status(job_id, True)
            else:
                edited.update_job(job_id, JobUpdate(enabled=True))

    fires_at = service.next_fire_time(job_id)
    assert chronos.job(job_id).next_run.replace(tzinfo=UTC) == fires_at
    with chronos.session_factory() as db:
        planned = module.plan_missed_runs([db.get(ScheduledJob, job_id)], fires_at + timedelta(minutes=10))
    assert [run.fire_time for run in planned] == [fires_at]


@pytest.mark.parametrize("change", [
    {"name": "renamed"},
    {"cron_expression": "0 9 * * mon-fri", "timezone_name": "Asia/Tokyo"},
], ids=["rename", "reschedule"])
async def test_next_run_of_a_disabled_job_with_named_weekdays_survives_a_save(chronos, change):
    nine_in_tokyo = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    job_id = chronos.add_job("job", nine_in_tokyo, enabled=False)
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        job.timezone_name = "Asia/Tokyo"
        if "name" in change:
            job.cron_expression = "0 9 * * mon-fri"
        db.commit()
        job_service.JobService(db).update_job(job_id, JobUpdate(**change))
    next_run = chronos.job(job_id).next_run
    assert next_run is not None
    assert next_run.hour == 0


@pytest.mark.parametrize("first, second", [
    (TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE),
    (TaskType.PIPELINE_EXIT_MAINTENANCE, TaskType.PIPELINE_ENTER_MAINTENANCE),
    (TaskType.PIPELINE_STOP, TaskType.PIPELINE_START),
    (TaskType.PIPELINE_START, TaskType.PIPELINE_STOP),
])
@pytest.mark.parametrize("manual, fails, runs", [
    (True, False, ["long", "second", "second"]),
    (False, False, ["long", "second"]),
    (True, True, ["long", "second", "first", "second"]),
    (False, True, ["long", "second", "first", "second"]),
])
async def test_a_run_during_the_catchup_leaves_out_the_replays_it_undoes(
        module, chronos, first, second, manual, fails, runs):
    chronos.add_job("long", minutes_ago(15), TaskType.PIPELINE_SNAPSHOT)
    chronos.add_job("first", minutes_ago(10), first)
    second_id = chronos.add_job("second", minutes_ago(5), second)
    chronos.blocked_job = "long"
    catchup = asyncio.create_task(chronos.replay(chronos.start()))
    assert await asyncio.to_thread(chronos.started.wait, 10)
    chronos.failing_job = "second" if fails else None
    if manual:
        with chronos.session_factory() as db:
            job_service.JobService(db).run_job(second_id, manual=True)
    else:
        module.SchedulerService.get_instance()._execute_job(second_id, "second")
    chronos.failing_job = None
    chronos.release.set()
    await catchup

    assert chronos.runs == runs
    assert chronos.start() == []


async def test_a_job_deleted_while_it_is_loaded_does_not_stop_the_load(chronos, monkeypatch):
    deleted_id = chronos.add_job("deleted", minutes_ago(10))
    kept_id = chronos.add_job("kept", minutes_ago(5))
    service = chronos.module.SchedulerService.get_instance()
    create_job = service.create_job

    def create_and_delete(job, **kwargs):
        scheduler_job_id = create_job(job, **kwargs)
        if job.id == deleted_id:
            with chronos.session_factory() as db:
                db.query(ScheduledJob).filter(ScheduledJob.id == deleted_id).delete()
                db.commit()
        return scheduler_job_id

    monkeypatch.setattr(service, "create_job", create_and_delete)
    plan = chronos.start()
    assert kept_id in [run.job_id for run in plan]
    await chronos.replay(plan)
    assert chronos.runs == ["kept"]


# ---------------------------------------------------------------------------
# A run in progress when the replay of its job is due: last_run is stored only when it ends
# ---------------------------------------------------------------------------

def run_on_schedule(chronos, job_id):
    chronos.module.SchedulerService.get_instance()._execute_job(job_id, "job")


@contextlib.asynccontextmanager
async def run_in_progress(chronos, name, run, job_id):
    """Start a run of the job in a thread and leave it in progress; it has ended after the block."""
    chronos.blocked_job = name
    running = asyncio.create_task(asyncio.to_thread(run, chronos, job_id))
    assert await asyncio.to_thread(chronos.started.wait, 10)
    try:
        yield
    finally:
        chronos.release.set()
        await running


@pytest.fixture
def release_when_waited_for(module, chronos):
    """End the run in progress once a replay reports that it waits for it."""
    class Release(logging.Handler):
        def emit(self, record):
            if "waits for the run in progress" in record.getMessage():
                chronos.release.set()

    handler = Release()
    previous_level = module.logger.level
    module.logger.setLevel(logging.INFO)
    module.logger.addHandler(handler)
    yield
    module.logger.removeHandler(handler)
    module.logger.setLevel(previous_level)


@pytest.mark.parametrize("run, runs", [(run_on_schedule, ["job"]), (run_by_hand, ["job", "job"])])
@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_run_in_progress_at_the_job_load_is_not_sent_again(chronos, run, runs):
    """A run by hand is not the missed run, which is replayed after it."""
    job_id = chronos.add_job("job", minutes_ago(5))
    async with run_in_progress(chronos, "job", run, job_id):
        await chronos.replay(chronos.start())
    assert chronos.runs == runs
    assert chronos.start() == []


STOP, START, QUERY = TaskType.PIPELINE_STOP, TaskType.PIPELINE_START, TaskType.QUERY_STUDIO


OLDER_THEN_AGAIN, OLDER_AFTER, OLDER_DROPPED = ["job", "older", "job"], ["job", "older"], ["job"]


@pytest.mark.parametrize("older, job, runs", [
    ([(STOP, "p1")], [(START, "p1")], OLDER_DROPPED),
    ([(STOP, "p2")], [(START, "p1")], OLDER_AFTER),
    ([(STOP, "p1")], [(TaskType.PIPELINE_REDO, "p1")], OLDER_THEN_AGAIN),
    ([(TaskType.PIPELINE_SNAPSHOT, "p1")], [(START, "p1")], OLDER_THEN_AGAIN),  # a snapshot stops its target first
    ([(STOP, "p2"), (STOP, "p1")], [(START, "p1")], OLDER_THEN_AGAIN),
    ([(STOP, "p1")], [(START, "p2"), (START, "p1")], OLDER_THEN_AGAIN),
    ([(STOP, "p1")], [(QUERY, "p1")], OLDER_AFTER),
    ([(QUERY, "p1")], [(START, "p1")], OLDER_AFTER),
    ([(QUERY, "p1"), (STOP, "p1")], [(QUERY, "p1"), (START, "p1")], OLDER_THEN_AGAIN),
], ids=["stop start", "other pipeline", "redo", "snapshot start", "older chained", "job chained", "job sets no state",
        "older sets no state", "both chained"])
@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_run_in_progress_at_the_job_load_stays_the_last_action(chronos, older, job, runs):
    """Each job is its action, then its chained ones. The other one was sent before the older one is replayed."""
    ids = {}
    for name, fire, actions in (("older", minutes_ago(10), older), ("job", minutes_ago(5), job)):
        ids[name] = chronos.add_job(name, fire, actions[0][0])
        with chronos.session_factory() as db:
            db.get(ScheduledJob, ids[name]).pipeline_id = actions[0][1]
            db.add_all(ChainedJobEvent(parent_job_id=ids[name], position=position, task_type=task_type,
                                       pipeline_id=pipeline_id)
                       for position, (task_type, pipeline_id) in enumerate(actions[1:]))
            db.commit()
    async with run_in_progress(chronos, "job", run_on_schedule, ids["job"]):
        await chronos.replay(chronos.start())
    assert chronos.runs == runs
    assert chronos.start() == []


PAIRS = {
    "stop start": (STOP, START, None),
    "enter exit": (TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE, None),
    "stop redo": (STOP, TaskType.PIPELINE_REDO, None),
    "stop snapshot": (STOP, TaskType.PIPELINE_SNAPSHOT, None),
    "stop, start chained": (STOP, QUERY, START),
}


@pytest.mark.parametrize("pair", PAIRS)
@pytest.mark.parametrize("run", [run_on_schedule, run_by_hand])
@pytest.mark.parametrize("stop_after", [["newer"], ["newer", "older"]], ids=["before older", "after older"])
@pytest.mark.parametrize("in_progress", [True, False])
@pytest.mark.usefixtures("release_when_waited_for")
async def test_the_last_missed_action_survives_a_stop(module, chronos, monkeypatch, pair, run, stop_after, in_progress):
    """The newer job runs, at the job load or after it, and Chronos stops before or after the older replay."""
    older, newer, chained = PAIRS[pair]
    chronos.add_job("older", minutes_ago(10), older)
    newer_id = chronos.add_job("newer", minutes_ago(5), newer)
    if chained:
        with chronos.session_factory() as db:
            db.add(ChainedJobEvent(parent_job_id=newer_id, position=0, task_type=chained, pipeline_id="p1"))
            db.commit()
    with monkeypatch.context() as stopping:
        if in_progress:
            async with run_in_progress(chronos, "newer", run, newer_id):
                plan = chronos.start()
                stopping.setattr(module, "is_stopping", lambda: chronos.release.is_set() and chronos.runs == stop_after)
                await chronos.replay(plan)
        else:
            plan = chronos.start()
            run(chronos, newer_id)
            stopping.setattr(module, "is_stopping", lambda: chronos.runs == stop_after)
            await chronos.replay(plan)
    await chronos.replay(chronos.start())

    assert chronos.runs[-1] == "newer", "the older action is not the last one"
    assert chronos.runs.count("older") <= 1
    assert chronos.runs.count("newer") <= 2
    if pair in ("stop start", "enter exit"):
        assert "older" not in chronos.runs
        if run is run_on_schedule:
            assert chronos.runs == ["newer"]
    assert chronos.start() == []


@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_replay_does_not_wait_for_a_run_that_changes_another_pipeline(chronos):
    chronos.add_job("stop", minutes_ago(10), STOP)
    other_id = chronos.add_job("other", minutes_ago(-60), QUERY)
    plan = chronos.start()
    async with run_in_progress(chronos, "other", run_by_hand, other_id):
        await chronos.replay(plan)
        assert not chronos.release.is_set()
    assert chronos.runs == ["other", "stop"]


async def test_a_run_that_ends_while_its_job_is_loaded_leaves_no_miss(chronos, monkeypatch, in_the_meantime):
    """Else the load stores the miss it read before the run cleared it."""
    job_id = chronos.add_job("job", minutes_ago(5))
    plan = app_module.plan_missed_runs

    def run_then_store(jobs, now, **kwargs):
        missed = plan(jobs, now, **kwargs)
        in_the_meantime(lambda: run_on_schedule(chronos, job_id))  # up to its commit, which waits for the load
        return missed

    with monkeypatch.context() as patch:
        patch.setattr(app_module, "plan_missed_runs", run_then_store)
        chronos.start()
    in_the_meantime.end()
    assert chronos.runs == ["job"]
    assert chronos.job(job_id).missed_run_at is None
    assert chronos.start() == []


async def test_a_run_is_not_sent_again_when_the_older_replay_does_not_run(chronos):
    """The waiting stop is disabled after the redo has run."""
    stop_id = chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(5), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    with chronos.session_factory() as db:
        job_service.JobService(db).toggle_job_status(stop_id, False)
    await chronos.replay(plan)
    assert chronos.runs == ["redo"]
    assert chronos.job(redo_id).missed_run_at is None


@pytest.mark.parametrize("another_miss", [False, True])
async def test_a_run_is_not_sent_again_when_the_older_miss_expires(chronos, another_miss):
    """Chronos stops after the redo has run; at the next start the stop is too old to be replayed."""
    stop_id = chronos.add_job("stop", minutes_ago(50), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(40), TaskType.PIPELINE_REDO)
    chronos.start()
    run_on_schedule(chronos, redo_id)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, stop_id).missed_run_at = minutes_ago(65)
        db.commit()
    if another_miss:
        chronos.add_job("query", minutes_ago(5), QUERY)
    plan = chronos.start()
    if plan:  # the app starts no catch-up without one
        await chronos.replay(plan)
    assert chronos.runs == ["redo"] + ["query"] * another_miss
    assert chronos.job(redo_id).missed_run_at is None


@pytest.mark.parametrize("redo_fire", [30, -30], ids=["missed before the stop", "not missed"])
@pytest.mark.parametrize("stop_between", [False, True])
async def test_a_scheduled_run_later_than_the_waiting_stop_stays_the_last(
        module, chronos, monkeypatch, redo_fire, stop_between):
    redo_id = chronos.add_job("redo", minutes_ago(redo_fire), TaskType.PIPELINE_REDO)
    chronos.add_job("stop", minutes_ago(15), STOP)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    if stop_between:
        with monkeypatch.context() as stopping:
            stopping.setattr(module, "is_stopping", lambda: "stop" in chronos.runs)
            await chronos.replay(plan)
        plan = chronos.start()
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop", "redo"]
    assert chronos.start() == []


async def test_a_job_sent_again_is_followed_by_the_later_ones_it_undoes(chronos):
    """The stop of p1 undoes the first redo, which in turn undoes the second on p2."""
    chronos.add_job("stop", minutes_ago(15), STOP)
    first_id = chronos.add_job("first", minutes_ago(-30), TaskType.PIPELINE_REDO)
    second_id = chronos.add_job("second", minutes_ago(-30), TaskType.PIPELINE_REDO)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, second_id).pipeline_id = "p2"
        db.add(ChainedJobEvent(parent_job_id=first_id, position=0, task_type=START, pipeline_id="p2"))
        db.commit()
    plan = chronos.start()
    run_on_schedule(chronos, first_id)
    run_on_schedule(chronos, second_id)
    await chronos.replay(plan)
    assert chronos.runs == ["first", "second", "stop", "first", "second"]


@pytest.mark.parametrize("stored_miss", [None, 40])
async def test_an_enter_due_during_the_run_of_an_exit_is_still_replayed(chronos, monkeypatch, stored_miss):
    """The job load has not reached the enter yet. Of the two, the enter was due last."""
    enter_id = chronos.add_job("enter", minutes_ago(3), missed_run_at=stored_miss and minutes_ago(stored_miss))
    exit_id = chronos.add_job("exit", minutes_ago(-60), TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, enter_id).cron_expression = "* * * * *"
        db.commit()
        service = job_service.JobService(db)
        began = minutes_ago(2) + timedelta(seconds=30)
        service._drop_undone_replays(db.get(ScheduledJob, exit_id), None, began)
        db.commit()
    plan = chronos.start()
    assert [run.job_id for run in plan] == [enter_id]
    assert plan[0].fire_time > began


@pytest.fixture
def chain_until_waited_for(module, chronos, monkeypatch):
    """The chained events of the jobs in slow_jobs end once a replay waits for them."""
    waited_for = threading.Event()
    slow_jobs = []

    class Handler(logging.Handler):
        def emit(self, record):
            if "waits for the run in progress" in record.getMessage():
                waited_for.set()

    async def execute_chain(parent, db):
        if parent.id in slow_jobs:
            assert waited_for.wait(10)
            chronos.runs.append("chain")

    handler = Handler()
    previous_level = module.logger.level
    module.logger.setLevel(logging.INFO)
    module.logger.addHandler(handler)
    monkeypatch.setattr(chain_execution_service, "execute_chain", execute_chain)
    yield SimpleNamespace(slow_jobs=slow_jobs, waited_for=waited_for)
    module.logger.removeHandler(handler)
    module.logger.setLevel(previous_level)


async def test_a_job_is_sent_again_after_the_chained_events_of_the_older_replay(chronos, chain_until_waited_for):
    """The older job stops the pipeline through a chained event that takes a while."""
    older_id = chronos.add_job("older", minutes_ago(10), QUERY)
    redo_id = chronos.add_job("redo", minutes_ago(5), TaskType.PIPELINE_REDO)
    with chronos.session_factory() as db:
        db.add(ChainedJobEvent(parent_job_id=older_id, position=0, task_type=STOP, pipeline_id="p1"))
        db.commit()
    chain_until_waited_for.slow_jobs.append(older_id)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "older", "chain", "redo"]


async def test_a_replay_not_needed_any_more_does_not_hold_back_the_others(chronos, chain_until_waited_for):
    """The chained events of the run that took its place are still in progress."""
    query_id = chronos.add_job("query", minutes_ago(10), QUERY)
    chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chain_until_waited_for.slow_jobs.append(query_id)
    plan = chronos.start()
    run_on_schedule(chronos, query_id)
    await chronos.replay(plan)
    assert chronos.runs == ["query", "exit"]
    assert not chain_until_waited_for.waited_for.is_set()
    chain_until_waited_for.waited_for.set()


async def test_a_replay_does_not_wait_for_the_runs_that_begin_meanwhile(module, chronos, monkeypatch):
    """A job that fires while its previous run or chained events are in progress would hold it back forever."""
    job_id = chronos.add_job("job", minutes_ago(5))
    plan = chronos.start()
    first, second = runs_in_progress.start_job_run(job_id), None
    still_waiting = module.SchedulerService._still_waiting

    def begin_the_second(service, run):
        nonlocal second
        if second is None:
            second = runs_in_progress.start_job_run(job_id)
            runs_in_progress.end_job_run(first)
        return still_waiting(service, run)

    monkeypatch.setattr(module.SchedulerService, "_still_waiting", begin_the_second)
    await asyncio.wait_for(chronos.replay(plan), 10)
    runs_in_progress.end_job_run(second)
    assert chronos.runs == ["job"]


async def test_a_stop_does_not_wait_for_the_run_a_replay_waits_for(module, chronos, monkeypatch):
    """The chained events of a run can take an hour."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("job", fire)
    plan = chronos.start()
    looks = []
    monkeypatch.setattr(module, "is_stopping", lambda: len(looks) > 0)
    still_waiting = module.SchedulerService._still_waiting

    def look(service, run):
        looks.append(run)
        return still_waiting(service, run)

    monkeypatch.setattr(module.SchedulerService, "_still_waiting", look)
    with runs_in_progress.track_job_run(job_id):
        await asyncio.wait_for(chronos.replay(plan), 10)
    assert chronos.runs == []
    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


async def test_a_run_during_the_replay_of_its_job_is_still_sent_again(chronos):
    """The end of the replay leaves the note of the later run, which the stop undoes."""
    redo_id = chronos.add_job("redo", minutes_ago(10), TaskType.PIPELINE_REDO)
    chronos.add_job("stop", minutes_ago(5), STOP)
    plan = chronos.start()
    chronos.blocked_job = "redo"
    catchup = asyncio.create_task(chronos.replay(plan))
    assert await asyncio.to_thread(chronos.started.wait, 10)
    await asyncio.to_thread(run_on_schedule, chronos, redo_id)
    chronos.release.set()
    await catchup
    assert chronos.runs == ["redo", "redo", "stop", "redo"]


async def test_a_run_is_not_sent_again_when_a_stop_prevented_the_older_replay(chronos, monkeypatch):
    """The stop job is disabled before the next start."""
    stop_id = chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(5), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)

    def leave(service, job, **kwargs):
        raise job_service.RunLeftToNextStart("stopping")

    with monkeypatch.context() as stopping:
        stopping.setattr(job_service.JobService, "_execute_job_logic", leave)
        await chronos.replay(plan)
    with chronos.session_factory() as db:
        job_service.JobService(db).toggle_job_status(stop_id, False)
    assert chronos.start() == []
    assert chronos.runs == ["redo"]


async def test_a_job_is_sent_again_after_an_older_replay_that_failed(chronos):
    """A command that timed out, or was applied in part, looks the same as one that Core Hub refused."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(5), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    chronos.failing_job = "stop"
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop", "redo"]


def set_columns(chronos, job_id, **columns):
    with chronos.session_factory() as db:
        for name, value in columns.items():
            setattr(db.get(ScheduledJob, job_id), name, value)
        db.commit()


@pytest.mark.parametrize("by_hand", ["another stop", "the missed stop"])
async def test_a_job_sent_again_does_not_undo_a_later_run_by_hand(chronos, by_hand):
    """Someone stops the pipeline after the redo, while the older stop still waits."""
    missed_id = chronos.add_job("missed stop", minutes_ago(10), STOP)
    other_id = chronos.add_job("other stop", minutes_ago(-60), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    run_by_hand(chronos, other_id if by_hand == "another stop" else missed_id)
    await chronos.replay(plan)
    assert chronos.runs[-1].endswith("stop"), chronos.runs
    assert chronos.start() == []


@pytest.mark.parametrize("before_the_load", [False, True])
async def test_a_run_by_hand_without_a_miss_stays_the_last(chronos, before_the_load):
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = None if before_the_load else chronos.start()
    run_by_hand(chronos, redo_id)
    await chronos.replay(chronos.start() if before_the_load else plan)
    assert chronos.runs == ["redo", "stop", "redo"]
    assert chronos.job(redo_id).missed_run_at is None


async def test_a_run_by_hand_of_a_disabled_job_is_not_noted(chronos):
    """Nothing sends a disabled job, and enabling it later must not find a miss."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO, enabled=False)
    chronos.start()
    run_by_hand(chronos, redo_id)
    assert chronos.job(redo_id).missed_run_at is None


ENTITY_STOP, ENTITY_REDO = TaskType.ENTITY_STOP, TaskType.ENTITY_REDO
GROUP_STOP, GROUP_REDO = TaskType.GROUP_STOP, TaskType.GROUP_REDO


@pytest.mark.parametrize("older, newer, again", [
    ((ENTITY_STOP, {"entity_ids": '["a"]'}), (ENTITY_REDO, {"entity_ids": '["b"]'}), False),
    ((ENTITY_STOP, {"entity_ids": '["a", "b"]'}), (ENTITY_REDO, {"entity_ids": '["b"]'}), True),
    ((GROUP_STOP, {"group_ids": '["a"]'}), (GROUP_REDO, {"group_ids": '["b"]'}), False),
    ((GROUP_STOP, {"group_ids": '["a"]'}), (GROUP_REDO, {"group_ids": '["a"]'}), True),
    ((GROUP_STOP, {"group_ids": '["a"]'}), (ENTITY_REDO, {"entity_ids": '["b"]'}), True),  # b may be in group a
    ((STOP, {"entity_ids": '["a"]'}), (ENTITY_REDO, {"entity_ids": '["b"]'}), True),
    ((ENTITY_STOP, {"entity_ids": "not json"}), (ENTITY_REDO, {"entity_ids": '["b"]'}), True),
    ((ENTITY_STOP, {}), (ENTITY_REDO, {"entity_ids": '["b"]'}), True),
], ids=["other entity", "shared entity", "other group", "same group", "group entity", "pipeline entity", "unreadable",
        "no entity"])
async def test_a_job_is_sent_again_only_when_the_targets_may_overlap(chronos, older, newer, again):
    chronos.add_job("older", minutes_ago(10), older[0], **older[1])
    newer_id = chronos.add_job("newer", minutes_ago(-30), newer[0], **newer[1])
    plan = chronos.start()
    run_on_schedule(chronos, newer_id)
    await chronos.replay(plan)
    assert chronos.runs == ["newer", "older"] + ["newer"] * again


@pytest.mark.parametrize("missed", [False, True])
async def test_a_fire_queued_after_the_catchup_is_not_a_missed_run(chronos, missed):
    """All the threads are busy: the stop is due, and has not begun."""
    if missed:
        chronos.add_job("query", minutes_ago(10), QUERY)
    stop_id = chronos.add_job("stop", minutes_ago(-30), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    start_id = chronos.add_job("start", minutes_ago(-30), START)
    plan = chronos.start()
    if plan:
        await chronos.replay(plan)
    due = minutes_ago(0)
    set_columns(chronos, stop_id, next_run=due)
    run_on_schedule(chronos, redo_id)
    run_on_schedule(chronos, start_id)
    assert chronos.job(redo_id).missed_run_at is None
    assert chronos.job(stop_id).next_run.replace(tzinfo=UTC) == due


@pytest.mark.parametrize("chained_pipeline", ["p1", "p2"])
async def test_an_exit_keeps_what_the_chained_events_of_an_enter_did(chronos, chained_pipeline):
    """The enter also stopped a pipeline, which the older redo starts again."""
    set_columns(chronos, chronos.add_job("redo", minutes_ago(10), TaskType.PIPELINE_REDO), pipeline_id=chained_pipeline)
    enter_id = chronos.add_job("enter", minutes_ago(-30))
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    with chronos.session_factory() as db:
        db.add(ChainedJobEvent(parent_job_id=enter_id, position=0, task_type=STOP, pipeline_id=chained_pipeline))
        db.commit()
    plan = chronos.start()
    run_on_schedule(chronos, enter_id)
    run_on_schedule(chronos, exit_id)
    await chronos.replay(plan)
    assert chronos.runs == ["enter", "exit", "redo", "enter", "exit"]
    assert chronos.start() == []


async def test_an_exit_drops_the_note_of_an_enter_that_ran(chronos, caplog):
    """Nothing is left of the enter, so it is not sent again."""
    chronos.add_job("snapshot", minutes_ago(10), TaskType.PIPELINE_SNAPSHOT)
    enter_id = chronos.add_job("enter", minutes_ago(-30))
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    plan = chronos.start()
    run_on_schedule(chronos, enter_id)
    with caplog.at_level("INFO"):
        run_on_schedule(chronos, exit_id)
    assert "'enter' is not replayed" not in caplog.text, "it has run"
    await chronos.replay(plan)
    assert chronos.runs == ["enter", "exit", "snapshot", "exit"]


@pytest.mark.parametrize("run", [run_on_schedule, run_by_hand])
async def test_a_run_during_the_older_replay_does_not_cancel_the_one_after_it(chronos, run):
    """The stop may take effect after the redo that ran beside it."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    chronos.blocked_job = "stop"
    catchup = asyncio.create_task(chronos.replay(plan))
    assert await asyncio.to_thread(chronos.started.wait, 10)
    await asyncio.to_thread(run, chronos, redo_id)
    chronos.release.set()
    await catchup
    assert chronos.runs == ["redo", "stop", "redo", "redo"]
    assert chronos.start() == []


async def test_a_job_rescheduled_after_its_run_is_still_sent_again(chronos):
    """A new schedule forgets the fires that were missed; this one was not."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    with chronos.session_factory() as db:
        job_service.JobService(db).update_job(redo_id, JobUpdate(cron_expression="0 0 1 1 *"))
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop", "redo"]


async def test_a_job_disabled_after_its_run_is_not_sent_again(chronos):
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    with chronos.session_factory() as db:
        job_service.JobService(db).update_job(redo_id, JobUpdate(enabled=False))
        job_service.JobService(db).update_job(redo_id, JobUpdate(enabled=True))
    assert chronos.job(redo_id).missed_run_at is None
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop"]


def change_job(chronos, job_id, **changes):
    with chronos.session_factory() as db:
        job_service.JobService(db).update_job(job_id, JobUpdate(**changes))


def test_every_task_type_is_known_to_change_the_state_of_a_pipeline_or_not():
    """One that is in neither set would be taken for one that changes nothing, and never be sent again."""
    changes_nothing = {
        TaskType.PIPELINE_AUDIT_PURGE, TaskType.QUERY_STUDIO, TaskType.AI_AGENT_RUN, TaskType.ENTITY_VALIDATE,
        TaskType.BRAIN_REINDEX, TaskType.VISUALIZE_REFRESH, TaskType.CORE_HUB_BACKUP,
    }
    assert STATE_TASK_TYPES | changes_nothing == set(TaskType)
    assert not STATE_TASK_TYPES & changes_nothing


def test_zero_is_not_the_same_action_as_nothing():
    assert job_service._comparable("audit_older_than_days", 0) == 0
    assert job_service._comparable("with_snapshot", False) is None


CHAINED_STOP = {"task_type": "pipeline_stop", "pipeline_id": "p1"}


@pytest.mark.parametrize("changes", [
    {"task_type": STOP}, {"task_type": STOP, "cron_expression": "0 0 1 1 *"}, {"pipeline_id": "p2"},
    {"entity_ids": ["e1"]}, {"with_snapshot": True}, {"chained_events": [CHAINED_STOP]},
], ids=["task type", "task type and schedule", "pipeline", "entities", "snapshot", "chained events"])
@pytest.mark.parametrize("when", ["after its run", "during its run", "during the older replay"])
async def test_a_job_whose_action_changed_is_not_sent_again(chronos, changes, when):
    """Its new action was never due."""
    chronos.add_job("snapshot", minutes_ago(10), TaskType.PIPELINE_SNAPSHOT)
    start_id = chronos.add_job("start", minutes_ago(-30), TaskType.PIPELINE_START)
    plan = chronos.start()
    if when == "during its run":
        async with run_in_progress(chronos, "start", run_on_schedule, start_id):
            change_job(chronos, start_id, **changes)
    else:
        run_on_schedule(chronos, start_id)
    if when == "after its run":
        change_job(chronos, start_id, **changes)
    if when == "during the older replay":
        async with catchup_in_progress(chronos, "snapshot", plan):
            change_job(chronos, start_id, **changes)
    else:
        await chronos.replay(plan)
    assert chronos.runs == ["start", "snapshot"]
    assert chronos.start() == []


@contextlib.asynccontextmanager
async def catchup_in_progress(chronos, name, plan):
    """The replay of this job is in progress during the block; the whole catch-up has ended after it."""
    chronos.blocked_job = name
    chronos.started.clear()
    chronos.release.clear()
    catchup = asyncio.create_task(chronos.replay(plan))
    try:
        assert await asyncio.to_thread(chronos.started.wait, 10)
        yield
    finally:
        chronos.release.set()
        await catchup


@pytest.mark.parametrize("changes", [
    {"name": "redo"}, {"cron_expression": "0 0 1 1 *"},
    # a form that sends every field
    {"cron_expression": "0 0 1 1 *", "task_type": TaskType.PIPELINE_REDO, "pipeline_id": "p1", "entity_ids": [],
     "group_ids": None, "with_snapshot": False, "chained_events": [CHAINED_STOP]},
], ids=["name", "schedule", "every field"])
@pytest.mark.parametrize("when", ["after its run", "during its run", "during the older replay"])
async def test_a_job_that_still_does_the_same_is_sent_again(chronos, changes, when):
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    if "chained_events" in changes:
        change_job(chronos, redo_id, chained_events=[CHAINED_STOP])
    plan = chronos.start()
    if when == "during its run":
        async with run_in_progress(chronos, "redo", run_on_schedule, redo_id):
            change_job(chronos, redo_id, **changes)
    else:
        run_on_schedule(chronos, redo_id)
    if when == "after its run":
        change_job(chronos, redo_id, **changes)
    if when == "during the older replay":
        async with catchup_in_progress(chronos, "stop", plan):
            change_job(chronos, redo_id, **changes)
    else:
        await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop", "redo"]


async def test_a_job_edited_as_its_run_ends_is_not_sent_again(chronos, monkeypatch):
    """The run ends after the edit is stored and before its new chained events are."""
    chronos.add_job("snapshot", minutes_ago(10), TaskType.PIPELINE_SNAPSHOT)
    start_id = chronos.add_job("start", minutes_ago(-30), TaskType.PIPELINE_START)
    plan = chronos.start()
    replace_chained_events = job_service.JobService._replace_chained_events

    def run_then_replace(*args):
        run_on_schedule(chronos, start_id)
        replace_chained_events(*args)

    monkeypatch.setattr(job_service.JobService, "_replace_chained_events", run_then_replace)
    change_job(chronos, start_id, chained_events=[CHAINED_STOP])
    await chronos.replay(plan)
    assert chronos.runs == ["start", "snapshot"]


async def test_a_job_saved_with_its_entities_in_another_order_is_sent_again(chronos):
    chronos.add_job("stop", minutes_ago(10), STOP)
    start_id = chronos.add_job("start", minutes_ago(-30), TaskType.ENTITY_START, entity_ids='["e1", "e2"]')
    plan = chronos.start()
    run_on_schedule(chronos, start_id)
    change_job(chronos, start_id, entity_ids=["e2", "e1"])
    await chronos.replay(plan)
    assert chronos.runs == ["start", "stop", "start"]


async def test_a_stop_before_another_older_replay_keeps_a_job_to_be_sent_again(chronos, monkeypatch):
    """The first older replay was sent and undid the job; the stop comes before the second one is."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    chronos.add_job("snapshot", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    execute = chronos.module.SchedulerService._execute_job
    with monkeypatch.context() as stopping:
        stopping.setattr(chronos.module.SchedulerService, "_execute_job", lambda service, job_id, name, due=None: (
            name != "snapshot" and execute(service, job_id, name, due)))
        await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop"]
    assert [run.job_name for run in chronos.start()] == ["snapshot", "redo"]


@pytest.mark.parametrize("last_fire", ["ran since", "missed since"])
def test_an_exit_before_the_job_load_reports_an_enter_missed_only_when_it_was(chronos, reported, last_fire):
    """The job runner ran the enter after its miss; one that fires every minute has missed a later fire since."""
    enter_id = chronos.add_job("enter", minutes_ago(10))
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    run_with_the_job_runner(chronos, enter_id)
    if last_fire == "missed since":
        with chronos.session_factory() as db:
            job = db.get(ScheduledJob, enter_id)
            job.cron_expression, job.last_run = "* * * * *", minutes_ago(5)
            db.commit()
    run_by_hand(chronos, exit_id)
    missed = [("missed", "enter", False)] if last_fire == "missed since" else []
    assert [event for event in reported if event[0] == "missed"] == missed
    assert chronos.start() == []


def test_a_job_that_the_job_runner_ran_before_the_job_load_does_not_wait(chronos):
    """No replay of it will undo the later run."""
    stop_id = chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    run_with_the_job_runner(chronos, stop_id)
    run_by_hand(chronos, redo_id)
    assert chronos.job(redo_id).missed_run_at is None


@pytest.fixture
def run_during(chronos, monkeypatch):
    """Run a job on schedule while a job is sent after the replay of "stop": {the job sent: the one to run}."""
    to_run = {}
    execute = chronos.execute

    def execute_and_run(service, job, **kwargs):
        result = execute(service, job, **kwargs)
        if "stop" in chronos.runs and job.name in to_run and not getattr(running, "nested", False):
            assert len(chronos.runs) < 30, "the catch-up goes on without an end"

            def run():
                running.nested = True
                run_on_schedule(chronos, to_run[job.name])

            thread = threading.Thread(target=run)
            thread.start()
            thread.join(10)
        return result

    running = threading.local()
    monkeypatch.setattr(chronos, "execute", execute_and_run)
    return to_run


async def test_two_jobs_do_not_have_each_other_sent_again_forever(chronos, run_during):
    """Each fires again while it is sent again, as jobs with long chained events may."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    jobs = {name: chronos.add_job(name, minutes_ago(-30), TaskType.PIPELINE_REDO) for name in ("x", "y")}
    plan = chronos.start()
    for job_id in jobs.values():
        run_on_schedule(chronos, job_id)
    run_during.update(jobs)
    await chronos.replay(plan)
    assert chronos.runs == ["x", "y", "stop", "x", "x", "y", "y"]
    assert chronos.start() == []


async def test_a_first_run_during_the_older_replay_is_not_sent_again(chronos):
    """It is the last one sent: a second full snapshot would be for nothing."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    async with catchup_in_progress(chronos, "stop", plan):
        await asyncio.to_thread(run_on_schedule, chronos, redo_id)
    assert chronos.runs == ["stop", "redo"]
    assert chronos.start() == []


async def test_a_job_that_runs_while_another_is_sent_again_is_sent_again_too(chronos, run_during):
    """Else the pipeline is not left stopped."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    last_id = chronos.add_job("last stop", minutes_ago(-30), STOP)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    run_on_schedule(chronos, last_id)
    run_during["redo"] = last_id
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "last stop", "stop", "redo", "last stop", "last stop"]


async def test_a_missed_run_undoes_a_job_that_was_sent_again_already(chronos, run_during):
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO, missed_run_at=minutes_ago(7),
                              missed_run_succeeded=True)
    chronos.add_job("snapshot", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    run_during["redo"] = redo_id
    plan = chronos.start()
    await chronos.replay(plan)
    assert chronos.runs[:5] == ["stop", "redo", "redo", "snapshot", "redo"]


async def test_a_job_sent_again_is_not_logged_or_counted_as_missed(module, chronos, monkeypatch, caplog):
    replayed = MagicMock()
    monkeypatch.setattr(module.chronos_metrics, "record_missed_run_replayed", replayed)
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    await chronos.stop_during_replay_of("stop", plan)
    with caplog.at_level("INFO"):
        await chronos.replay(chronos.start())
    assert chronos.runs == ["redo", "stop", "redo"]
    assert "'redo' missed" not in caplog.text
    assert "'redo', which ran at" in caplog.text
    assert replayed.call_count == 1, "the stop"


async def test_a_run_by_hand_of_a_job_edited_meanwhile_leaves_its_missed_run(chronos):
    """The missed run is still due, with the new action; a later replay may undo the run by hand."""
    start_id = chronos.add_job("start", minutes_ago(10), TaskType.PIPELINE_START)
    snapshot_id = chronos.add_job("snapshot", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    chronos.start()
    async with run_in_progress(chronos, "start", run_by_hand, start_id):
        change_job(chronos, start_id, with_snapshot=True)
    assert [run.job_id for run in chronos.start()] == [start_id, snapshot_id]


async def test_an_enter_with_chained_events_is_sent_again_after_an_exit_during_the_older_replay(chronos, reported):
    chronos.add_job("redo", minutes_ago(10), TaskType.PIPELINE_REDO)
    enter_id = chronos.add_job("enter", minutes_ago(-30))
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    change_job(chronos, enter_id, chained_events=[CHAINED_STOP])
    plan = chronos.start()
    run_on_schedule(chronos, enter_id)
    async with catchup_in_progress(chronos, "redo", plan):
        await asyncio.to_thread(run_on_schedule, chronos, exit_id)
    assert chronos.runs == ["enter", "redo", "exit", "enter", "exit"]
    assert [event for event in reported if event[0] == "missed"] == [("missed", "redo", True)]


@pytest.mark.parametrize("later", ["no fire", "a later fire missed", "too long ago"])
async def test_a_job_sent_again_by_the_next_start_is_not_reported_missed(chronos, reported, later):
    """A stop came after the older replay, before the job was sent again."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    await chronos.stop_during_replay_of("stop", plan)
    if later != "no fire":
        with chronos.session_factory() as db:
            job = db.get(ScheduledJob, redo_id)
            job.missed_run_at = minutes_ago(70 if later == "too long ago" else 8)
            if later == "a later fire missed":
                fire = minutes_ago(5)
                job.cron_expression, job.next_run = f"{fire.minute} {fire.hour} * * *", fire
                job.last_run = minutes_ago(8)
            db.commit()
    plan = chronos.start()
    chronos.start()  # a start that did not come to the replay
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop"] + ["redo"] * (later != "too long ago")
    assert [event for event in reported if event[0] == "missed"] == [
        ("missed", "stop", True)] + [("missed", "redo", True)] * (later == "a later fire missed")
    assert chronos.job(redo_id).missed_run_at is None
    assert chronos.start() == []


@pytest.mark.parametrize("chained", [False, True])
async def test_a_dropped_miss_is_reported_though_an_earlier_run_took_place(chronos, reported, chained):
    """An earlier start noted the run; a later fire was missed, and the job load has not come to it."""
    chronos.add_job("redo", minutes_ago(55), TaskType.PIPELINE_REDO)
    enter_id = chronos.add_job("enter", minutes_ago(5), missed_run_at=minutes_ago(50), missed_run_succeeded=True)
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    if chained:
        with chronos.session_factory() as db:
            db.add(ChainedJobEvent(parent_job_id=enter_id, position=0, task_type=STOP, pipeline_id="p1"))
            db.commit()
    run_by_hand(chronos, exit_id)
    assert [event for event in reported if event[0] == "missed"] == [("missed", "enter", False)]
    await chronos.replay(chronos.start())
    assert chronos.runs == ["exit", "redo"] + ["enter"] * chained + ["exit"]


@pytest.mark.parametrize("load", ["no jobs", "fails"])
def test_the_catchup_ends_when_the_load_finds_nothing_to_replay(chronos, monkeypatch, load):
    if load == "fails":
        monkeypatch.setattr(app_module, "_load_enabled_jobs", MagicMock(side_effect=RuntimeError("boom")))
    assert chronos.start() == []
    assert catch_up_ended.is_set()


def test_the_catchup_does_not_end_at_a_load_that_found_a_miss(chronos):
    chronos.add_job("stop", minutes_ago(10), STOP)
    assert chronos.start()
    assert not catch_up_ended.is_set()


@pytest.fixture
def reported(monkeypatch):
    """The run events sent to Core Hub, as (event, job, catchUp)."""
    events = []
    monkeypatch.setattr(run_events.reporter, "report", lambda body: events.append(
        (body["event"], body["run"]["name"], body.get("catchUp"))))
    return events


async def test_a_job_sent_again_is_not_reported_missed(chronos, reported):
    """Its fire was not missed: it ran, and runs once more."""
    chronos.add_job("stop", minutes_ago(10), STOP)
    redo_id = chronos.add_job("redo", minutes_ago(-30), TaskType.PIPELINE_REDO)
    plan = chronos.start()
    run_on_schedule(chronos, redo_id)
    await chronos.replay(plan)
    assert chronos.runs == ["redo", "stop", "redo"]
    assert [event for event in reported if event[0] == "missed"] == [("missed", "stop", True)]
    assert reported.count(("started", "redo", None)) == 2


@pytest.mark.parametrize("enter", ["has run", "waits", "is not loaded yet"])
async def test_a_dropped_replay_is_reported_missed_unless_the_job_has_run(chronos, reported, enter):
    chronos.add_job("snapshot", minutes_ago(10), TaskType.PIPELINE_SNAPSHOT)
    enter_id = chronos.add_job("enter", minutes_ago(-30 if enter == "has run" else 5))
    exit_id = chronos.add_job("exit", minutes_ago(-30), TaskType.PIPELINE_EXIT_MAINTENANCE)
    if enter != "is not loaded yet":
        chronos.start()
    if enter == "has run":
        run_on_schedule(chronos, enter_id)
    run_on_schedule(chronos, exit_id)
    missed = [] if enter == "has run" else [("missed", "enter", False)]
    assert [event for event in reported if event[0] == "missed"] == missed


async def test_an_exit_drops_both_marks_of_an_enter_not_loaded_yet(chronos):
    """An earlier start left missed_run_at, and a later fire has passed since."""
    chronos.add_job("enter", minutes_ago(10), missed_run_at=minutes_ago(40))
    exit_id = chronos.add_job("exit", minutes_ago(-60), TaskType.PIPELINE_EXIT_MAINTENANCE)
    run_by_hand(chronos, exit_id)
    assert chronos.start() == []


async def test_an_exit_before_the_load_reaches_its_enter_drops_it(chronos):
    exit_id = chronos.add_job("exit", minutes_ago(-60), TaskType.PIPELINE_EXIT_MAINTENANCE)
    enter_id = chronos.add_job("enter", minutes_ago(5))
    run_by_hand(chronos, exit_id)
    assert chronos.start() == []
    assert chronos.job(enter_id).next_run.replace(tzinfo=UTC) > datetime.now(UTC)


@pytest.mark.parametrize("newer, runs", [
    (TaskType.PIPELINE_EXIT_MAINTENANCE, ["newer"]),
    (TaskType.PIPELINE_REDO, ["newer", "enter", "newer"]),
], ids=["exit", "redo"])
async def test_a_job_saved_before_the_job_load_still_waits(chronos, scheduler, newer, runs):
    """The save puts it in the scheduler, and keeps its next_run as the evidence of the miss."""
    enter_id = chronos.add_job("enter", minutes_ago(5))
    newer_id = chronos.add_job("newer", minutes_ago(-60), newer)
    with chronos.session_factory() as db:
        job_service.JobService(db).update_job(enter_id, JobUpdate(name="enter"))
    assert scheduler.next_fire_time(enter_id) is not None
    run_on_schedule(chronos, newer_id)
    await chronos.replay(chronos.start())
    assert chronos.runs == runs


@pytest.mark.usefixtures("scheduler")
async def test_an_exit_leaves_the_next_run_of_a_scheduled_enter_that_fires(chronos):
    """Its next_run stays due until its run in progress has ended."""
    exit_id = chronos.add_job("exit", minutes_ago(-60), TaskType.PIPELINE_EXIT_MAINTENANCE)
    enter_id = chronos.add_job("enter", minutes_ago(-30))
    chronos.start()
    fire = minutes_ago(0)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, enter_id).next_run = fire
        db.commit()
    with runs_in_progress.track_job_run(enter_id):
        run_by_hand(chronos, exit_id)
    assert chronos.job(enter_id).next_run.replace(tzinfo=UTC) == fire


@pytest.mark.parametrize("unreadable", ["older", "job"])
@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_job_whose_pipelines_cannot_be_read_may_change_any(chronos, monkeypatch, unreadable):
    """Else a failed read would leave the pipeline as the older stop left it."""
    ids = {"older": chronos.add_job("older", minutes_ago(10), STOP),
           "job": chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_REDO)}
    chained_events_of = pipeline_changes._chained_events_of

    def fail_for_one(db, job_id):
        if job_id == ids[unreadable]:
            raise RuntimeError("database is locked")
        return chained_events_of(db, job_id)

    monkeypatch.setattr(pipeline_changes, "_chained_events_of", fail_for_one)
    async with run_in_progress(chronos, "job", run_on_schedule, ids["job"]):
        await chronos.replay(chronos.start())
    assert chronos.runs == ["job", "older", "job"]


@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_run_in_progress_at_the_job_load_that_fails_is_replayed(chronos, monkeypatch):
    """It began before Core Hub was reachable."""
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    execute = chronos.execute

    def fail_the_first(service, job, **kwargs):
        first = not chronos.runs
        result = execute(service, job, **kwargs)
        return (False, "Failed to connect", {}) if first else result

    monkeypatch.setattr(chronos, "execute", fail_the_first)
    async with run_in_progress(chronos, "exit", run_on_schedule, job_id):
        await chronos.replay(chronos.start())
    assert chronos.runs == ["exit", "exit"]


@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_replay_does_not_overlap_a_run_by_hand_in_progress(chronos, monkeypatch):
    """Started after the plan, it cancels nothing: an older replay may undo it."""
    job_id = chronos.add_job("job", minutes_ago(5))
    plan = chronos.start()
    last_runs = []
    execute = chronos.execute

    def note_the_last_run(service, job, **kwargs):
        last_runs.append(chronos.job(job_id).last_run)
        return execute(service, job, **kwargs)

    monkeypatch.setattr(chronos, "execute", note_the_last_run)
    async with run_in_progress(chronos, "job", run_by_hand, job_id):
        await chronos.replay(plan)
    assert chronos.runs == ["job", "job"]
    assert last_runs[1] is not None, "the run by hand had ended"


async def test_a_run_killed_after_the_job_load_is_still_missed(chronos):
    """The load moves next_run on: the miss has to stay stored until the result of the run is."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("job", fire)
    async with run_in_progress(chronos, "job", run_on_schedule, job_id):
        chronos.start()
        # What a kill at this point leaves in the database is what the next start reads
        assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


@pytest.mark.usefixtures("release_when_waited_for")
async def test_the_replays_after_a_run_in_progress_wait_for_its_end(chronos, monkeypatch):
    """A stop sent during the redo could take effect before it."""
    redo_id = chronos.add_job("redo", minutes_ago(10), TaskType.PIPELINE_REDO)
    chronos.add_job("stop", minutes_ago(5), STOP)
    redo_ended = []
    execute = chronos.execute

    def note_the_redo(service, job, **kwargs):
        if job.name == "stop":
            redo_ended.append(chronos.job(redo_id).last_run is not None)
        return execute(service, job, **kwargs)

    monkeypatch.setattr(chronos, "execute", note_the_redo)
    async with run_in_progress(chronos, "redo", run_by_hand, redo_id):
        await chronos.replay(chronos.start())
    assert chronos.runs == ["redo", "stop", "redo"], "the redo began after the stop was due"
    assert redo_ended == [True]


def test_a_scheduled_run_is_noted_before_it_opens_the_database(module, monkeypatch):
    noted = []

    def get_db():
        noted.append([run.job_id for run in runs_in_progress.job_runs_in_progress()] == [1])
        yield SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(database, "get_db", get_db)
    monkeypatch.setattr(module.SchedulerService, "_run_and_record", lambda *args: True)
    module.SchedulerService.get_instance()._execute_job(1, "job")
    assert noted == [True]
    assert not runs_in_progress.job_runs_in_progress()


@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_miss_is_replayed_after_a_run_in_progress_that_left_no_result(chronos, monkeypatch):
    job_id = chronos.add_job("job", minutes_ago(5))
    execute = chronos.execute

    def fail_the_first(service, job, **kwargs):
        first = not chronos.runs
        result = execute(service, job, **kwargs)
        if first:
            raise RuntimeError("boom")  # rolls back last_run
        return result

    async def replay_during_the_run():
        async with run_in_progress(chronos, "job", run_by_hand, job_id):
            await chronos.replay(chronos.start())

    monkeypatch.setattr(chronos, "execute", fail_the_first)
    with pytest.raises(HTTPException, match="boom"):
        await replay_during_the_run()
    assert chronos.runs == ["job", "job"]
    assert chronos.start() == []


@pytest.mark.usefixtures("release_when_waited_for")
async def test_a_stop_while_a_replay_waits_leaves_it_to_the_next_start(module, chronos, monkeypatch):
    fire = minutes_ago(5)
    job_id = chronos.add_job("job", fire)

    def stop(service, job, **kwargs):
        chronos.execute(service, job, **kwargs)
        monkeypatch.setattr(module, "is_stopping", lambda: True)
        raise job_service.RunLeftToNextStart("stopping")

    monkeypatch.setattr(job_service.JobService, "_execute_job_logic", stop)
    async with run_in_progress(chronos, "job", run_on_schedule, job_id):
        await chronos.replay(chronos.start())
    assert chronos.runs == ["job"]
    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


def edit(chronos, job_id, change):
    with chronos.session_factory() as db:
        service = job_service.JobService(db)
        if change == "delete":
            service.delete_job(job_id)
        elif change == "reschedule":
            service.update_job(job_id, JobUpdate(cron_expression="0 0 1 1 *"))
        elif change == "rename":
            service.update_job(job_id, JobUpdate(name="renamed"))
        else:
            service.toggle_job_status(job_id, False)
            if change == "disable and enable":
                service.toggle_job_status(job_id, True)


EDITS = [("disable", False), ("disable and enable", False), ("reschedule", False), ("delete", False), ("rename", True)]


async def test_a_job_enabled_again_during_the_catchup_is_not_replayed(chronos):
    chronos.add_job("enter", minutes_ago(10))
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.add_job("last", minutes_ago(4))
    chronos.blocked_job = "enter"
    catchup = asyncio.create_task(chronos.replay(chronos.start()))
    assert await asyncio.to_thread(chronos.started.wait, 10)
    edit(chronos, job_id, "disable and enable")
    chronos.release.set()
    await catchup

    assert chronos.runs == ["enter", "last"], "a skipped replay does not stop the others"


# ---------------------------------------------------------------------------
# A job edited while the job load is running: the API answers from worker threads
# ---------------------------------------------------------------------------

@pytest.fixture
def scheduler(module, chronos, monkeypatch):
    """The scheduler service, shared by the job load and what edits a job."""
    service = module.SchedulerService.get_instance()
    monkeypatch.setattr(job_service, "scheduler_service", service)
    monkeypatch.setattr(sys.modules["gluesync_scheduler.services.scheduler_service"], "scheduler_service", service)
    return service


def call_once(monkeypatch, scheduler, method, job_id, before=lambda: None, after=lambda: None):
    """Call before and after around the first call of this scheduler method for the job."""
    original = getattr(scheduler, method)

    def patched(job, **kwargs):
        if getattr(job, "id", job) != job_id:
            return original(job, **kwargs)
        monkeypatch.setattr(scheduler, method, original)
        before()
        result = original(job, **kwargs)
        after()
        return result

    monkeypatch.setattr(scheduler, method, patched)


def is_scheduled(scheduler, job_id):
    return scheduler.scheduler.get_job(f"job_{job_id}") is not None


@pytest.mark.parametrize("change, scheduled, replayed", [
    ("disable", False, False),
    ("delete", False, False),
    ("disable and enable", True, False),
    ("reschedule", True, False),
    ("rename", True, True),
])
async def test_a_job_edited_before_its_turn_in_the_job_load(
        chronos, scheduler, monkeypatch, change, scheduled, replayed):
    first_id = chronos.add_job("first", minutes_ago(10))
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    last_id = chronos.add_job("last", minutes_ago(4))
    call_once(monkeypatch, scheduler, "create_job", first_id, before=lambda: edit(chronos, job_id, change))

    plan = chronos.start()

    assert [run.job_id for run in plan] == ([first_id, job_id, last_id] if replayed else [first_id, last_id])
    assert is_scheduled(scheduler, job_id) == scheduled
    assert is_scheduled(scheduler, last_id)
    job = chronos.job(job_id)
    assert (job is None) == (change == "delete")
    if job is not None:
        assert job.missed_run_at == (fire.replace(tzinfo=None) if replayed else None)


async def test_a_fire_due_during_the_job_load_is_replayed(chronos, scheduler, monkeypatch):
    fire = minutes_ago(5)
    first_id = chronos.add_job("first", fire + timedelta(days=1))
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    clock = [fire - timedelta(seconds=1)]
    monkeypatch.setattr(app_module, "datetime", SimpleNamespace(now=lambda tz: clock[0]))
    call_once(monkeypatch, scheduler, "create_job", first_id,
              after=lambda: clock.append(clock.pop() + timedelta(seconds=2)))

    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, fire)]


@pytest.mark.parametrize("plan_time, missed", [(timedelta(milliseconds=-1), False), (timedelta(0), True)])
async def test_a_fire_due_at_the_turn_of_its_job_runs_once(chronos, scheduler, monkeypatch, plan_time, missed):
    """By the clock of the scheduler the fire has passed: it is either replayed or still scheduled."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    monkeypatch.setattr(app_module, "datetime", SimpleNamespace(now=lambda tz: fire + plan_time))

    assert [run.fire_time for run in chronos.start()] == ([fire] if missed else [])
    next_run = fire + timedelta(days=1) if missed else fire
    assert scheduler.next_fire_time(job_id) == next_run
    assert chronos.job(job_id).next_run == next_run.replace(tzinfo=None)


async def test_the_job_load_reports_a_miss_that_is_too_old_to_replay(chronos, monkeypatch):
    from gluesync_scheduler.services import run_events
    reporter = MagicMock()
    monkeypatch.setattr(run_events, "reporter", reporter)
    job_id = chronos.add_job("old", minutes_ago(120))
    chronos.add_job("recent", minutes_ago(5))

    assert [run.job_name for run in chronos.start()] == ["recent"]

    (event,), _ = reporter.report.call_args
    assert reporter.report.call_count == 1
    assert (event["event"], event["run"]["scheduleId"], event["catchUp"]) == ("missed", str(job_id), False)


async def test_the_job_load_orders_the_replays_by_fire_time(chronos):
    chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.add_job("enter", minutes_ago(10))
    await chronos.replay(chronos.start())
    assert chronos.runs == ["enter", "exit"]


def end_job(chronos, scheduler, job_id, change):
    """Everything that disables or deletes a job from a thread."""
    if change == "visualization gone":
        visualize_refresh.disable_visualize_schedule(job_id)
    elif change == "FIRE_ONCE":
        scheduler._execute_job(job_id, "exit")
    else:
        edit(chronos, job_id, change)


class ReportingLock:
    """job_changes, telling when a thread has to wait for it."""

    def __init__(self):
        self.lock = threading.RLock()
        self.waited_for = threading.Event()

    def __enter__(self):
        if not self.lock.acquire(blocking=False):
            self.waited_for.set()
            self.lock.acquire()

    def __exit__(self, *_exc):
        self.lock.release()


@pytest.fixture
def in_the_meantime(module, monkeypatch):
    """Start work in a thread, and go on once it ended or waits for the caller."""
    lock = ReportingLock()
    for user in (app_module, job_service, visualize_refresh, module):
        monkeypatch.setattr(user, "job_changes", lock)
    threads = []

    def start(work):
        def run():
            try:
                work()
            finally:
                lock.waited_for.set()

        threads.append(threading.Thread(target=run))
        threads[0].start()
        assert lock.waited_for.wait(10)

    start.end = lambda: threads[0].join(10)
    return start


@pytest.mark.parametrize("change", ["disable", "delete", "visualization gone", "FIRE_ONCE"])
async def test_a_job_ended_while_it_is_loaded_is_not_left_scheduled(
        chronos, scheduler, monkeypatch, in_the_meantime, change):
    monkeypatch.setenv("FIRE_ONCE", str(change == "FIRE_ONCE"))
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    call_once(monkeypatch, scheduler, "create_job", job_id, before=lambda: in_the_meantime(
        lambda: end_job(chronos, scheduler, job_id, change)))

    chronos.start()
    await asyncio.to_thread(in_the_meantime.end)

    job = chronos.job(job_id)
    assert job is None if change == "delete" else not job.enabled
    assert not is_scheduled(scheduler, job_id)


@pytest.mark.parametrize("change", ["disable", "delete"])
async def test_a_job_loaded_while_it_is_ended_is_not_left_scheduled(
        chronos, scheduler, monkeypatch, in_the_meantime, change):
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    call_once(monkeypatch, scheduler, "remove_job", job_id, after=lambda: in_the_meantime(chronos.start))

    edit(chronos, job_id, change)
    await asyncio.to_thread(in_the_meantime.end)

    assert not is_scheduled(scheduler, job_id)
    job = chronos.job(job_id)
    assert job is None if change == "delete" else job.missed_run_at is None


@pytest.mark.parametrize("moment", ["command in progress", "next_run being stored", "replay in progress"])
async def test_a_job_rescheduled_while_its_run_ends_is_replayed_when_its_new_fire_is_missed(
        chronos, scheduler, monkeypatch, in_the_meantime, moment):
    replay = moment == "replay in progress"
    old_fire, new_fire = minutes_ago(5 if replay else -120), minutes_ago(-60)
    job_id = chronos.add_job("exit", old_fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    plan = chronos.start()
    assert len(plan) == replay
    saved_at = []

    def reschedule():
        saved_at.append(datetime.now(UTC).replace(tzinfo=None))
        with chronos.session_factory() as db:
            job_service.JobService(db).update_job(
                job_id, JobUpdate(cron_expression=f"{new_fire.minute} {new_fire.hour} * * *"))

    if moment != "next_run being stored":
        monkeypatch.setattr(job_service.JobService, "_execute_job_logic",
                            lambda service, job, **kwargs: in_the_meantime(reschedule) or chronos.execute(service, job))
    else:  # the run has read the old fire from the scheduler
        call_once(monkeypatch, scheduler.scheduler, "get_job", f"job_{job_id}",
                  after=lambda: in_the_meantime(reschedule))
    if replay:
        await chronos.replay(plan)
    else:
        scheduler._execute_job(job_id, "exit")
    await asyncio.to_thread(in_the_meantime.end)

    assert chronos.runs == ["exit"]
    assert scheduler.next_fire_time(job_id) == new_fire
    assert chronos.job(job_id).next_run == new_fire.replace(tzinfo=None)
    assert chronos.job(job_id).missed_run_at is None
    assert chronos.job(job_id).last_run < saved_at[0], "a later one could hide a miss of the new schedule"

    scheduler.scheduler.remove_all_jobs()  # Chronos is down at the new fire
    monkeypatch.setattr(app_module, "datetime", SimpleNamespace(now=lambda tz: new_fire + timedelta(minutes=10)))
    assert [(run.job_id, run.fire_time) for run in chronos.start()] == [(job_id, new_fire)]


@pytest.mark.parametrize("result", ["success", "failure"])
async def test_a_run_by_hand_that_ends_while_the_job_is_rescheduled_does_not_keep_the_old_miss(
        chronos, monkeypatch, in_the_meantime, result):
    """The edit has read the job, without a missed run, and has not stored the new schedule yet."""
    chronos.failing_job = "exit" if result == "failure" else None
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    start_from_now = job_service.JobService._start_schedule_from_now

    def after_the_run(service, job, was_enabled):
        in_the_meantime(lambda: run_by_hand(chronos, job_id))
        start_from_now(service, job, was_enabled)

    monkeypatch.setattr(job_service.JobService, "_start_schedule_from_now", after_the_run)
    edit(chronos, job_id, "reschedule")
    await asyncio.to_thread(in_the_meantime.end)

    assert chronos.runs == ["exit"]
    assert chronos.job(job_id).missed_run_at is None
    assert chronos.start() == []


async def test_a_run_by_hand_that_ends_during_the_job_load_does_not_store_a_miss_it_skipped(
        chronos, scheduler, monkeypatch, in_the_meantime):
    """The load has found the miss too old, and has not stored the new next_run yet."""
    job_id = chronos.add_job("start", minutes_ago(120), TaskType.PIPELINE_START)
    call_once(monkeypatch, scheduler, "create_job", job_id, before=lambda: in_the_meantime(
        lambda: run_by_hand(chronos, job_id)))

    assert chronos.start() == []
    await asyncio.to_thread(in_the_meantime.end)

    assert chronos.runs == ["start"]
    assert chronos.job(job_id).missed_run_at is None


def new_job(name="exit", **fields):
    return JobCreate(name=name, task_type=TaskType.PIPELINE_EXIT_MAINTENANCE, pipeline_id="p1",
                     cron_expression="0 0 1 1 *", timezone_name="UTC", **fields)


def create(chronos, **fields):
    with chronos.session_factory() as db:
        return job_service.JobService(db).create_job(new_job(**fields)).id


@pytest.mark.parametrize("change", ["disable", "delete", "visualization gone", "FIRE_ONCE"])
@pytest.mark.parametrize("request_type", ["create", "update"])
async def test_a_job_ended_while_it_is_saved_is_not_left_scheduled(
        chronos, scheduler, monkeypatch, in_the_meantime, request_type, change):
    """The request has stored the job as enabled and is about to schedule it."""
    monkeypatch.setenv("FIRE_ONCE", str(change == "FIRE_ONCE"))
    job_id = 1 if request_type == "create" else chronos.add_job("exit", minutes_ago(-120))
    call_once(monkeypatch, scheduler, f"{request_type}_job", job_id, before=lambda: in_the_meantime(
        lambda: end_job(chronos, scheduler, job_id, change)))

    if request_type == "create":
        assert create(chronos) == job_id
    else:
        edit(chronos, job_id, "reschedule")
    await asyncio.to_thread(in_the_meantime.end)

    job = chronos.job(job_id)
    assert job is None if change == "delete" else not job.enabled
    assert not is_scheduled(scheduler, job_id)


async def test_an_update_starts_from_the_row_as_it_is_stored_now(chronos, scheduler):
    """The caller read the job before a thread disabled it."""
    job_id = chronos.add_job("exit", minutes_ago(-120))
    with chronos.session_factory() as db:
        read_before = db.get(ScheduledJob, job_id)
        edit(chronos, job_id, "disable")
        job_service.JobService(db).update_job(job_id, JobUpdate(enabled=True))
        assert read_before.enabled
    assert chronos.job(job_id).enabled
    assert is_scheduled(scheduler, job_id)


@pytest.mark.parametrize("request_type", ["create", "update"])
async def test_the_webhooks_of_a_saved_job_do_not_hold_up_other_changes(
        chronos, scheduler, monkeypatch, request_type):
    """They wait for Core Hub, or for the event loop, where the job load may wait for the other change."""
    other_id = chronos.add_job("other", minutes_ago(-120))
    changed = []

    def webhooks(*_args):
        other = threading.Thread(target=lambda: edit(chronos, other_id, "disable"))
        other.start()
        other.join(10)
        changed.append(not other.is_alive())

    monkeypatch.setattr(chain_execution_service, "sync_register_webhooks_for_events", webhooks)
    monkeypatch.setattr(chain_execution_service, "sync_refresh_webhooks_for_events", webhooks)
    events = [{"task_type": TaskType.PIPELINE_START, "pipeline_id": "p1"}]

    if request_type == "create":
        create(chronos, chained_events=events)
    else:
        job_id = chronos.add_job("job", minutes_ago(-120))
        with chronos.session_factory() as db:
            for update in (JobUpdate(chained_events=events), JobUpdate(pipeline_id="p2")):  # both change them
                job_service.JobService(db).update_job(job_id, update)

    assert changed == [True] * (1 if request_type == "create" else 2)


@pytest.mark.parametrize("change, kept", [("enable", True), ("rename", True), ("reschedule", False)])
async def test_a_due_fire_the_scheduler_has_not_started_yet(chronos, scheduler, monkeypatch, change, kept):
    """The job load holds the event loop: a fire that comes due after the turn of its job starts when it ends."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    monkeypatch.setattr(app_module, "datetime", SimpleNamespace(now=lambda tz: fire - timedelta(seconds=1)))
    assert chronos.start() == []

    if change == "enable":
        with chronos.session_factory() as db:
            job_service.JobService(db).toggle_job_status(job_id, True)
    else:
        edit(chronos, job_id, change)

    assert (scheduler.next_fire_time(job_id) == fire) == kept
    assert chronos.job(job_id).command == f"Scheduled job ID: job_{job_id}"
    if change == "rename":
        assert list(scheduler.scheduler.get_job(f"job_{job_id}").args) == [job_id, "renamed"]


@pytest.fixture
def failing_load(chronos):
    """The job load cannot store missed_run_at; what comes after it can write again."""
    def start():
        engine = database.engine
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TRIGGER refuse BEFORE UPDATE OF missed_run_at ON scheduled_jobs "
                "BEGIN SELECT RAISE(ABORT, 'refused'); END")
        plan = chronos.start()
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TRIGGER refuse")
        return plan
    return start


@pytest.mark.parametrize("change, replayed", [(None, True), *EDITS])
async def test_a_miss_the_job_load_could_not_store_is_replayed_unless_edited(chronos, failing_load, change, replayed):
    job_id = chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    plan = failing_load()
    assert chronos.job(job_id).missed_run_at is None
    if change:
        edit(chronos, job_id, change)

    await chronos.replay(plan)
    assert len(chronos.runs) == (1 if replayed else 0)


async def test_replay_runs_when_its_job_cannot_be_read(chronos, monkeypatch):
    chronos.add_job("exit", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    plan = chronos.start()
    working = database.SessionLocal

    def fail_once():
        monkeypatch.setattr(database, "SessionLocal", working)
        raise RuntimeError("database is locked")

    monkeypatch.setattr(database, "SessionLocal", fail_once)
    await chronos.replay(plan)
    assert chronos.runs == ["exit"]


@pytest.mark.parametrize("fold", [0, 1])
async def test_replay_of_a_fire_in_the_repeated_hour(module, chronos, fold):
    """Python never finds a repeated wall time equal to the same instant in another time zone."""
    fire = datetime(2026, 10, 25, 2, 30, tzinfo=get_zone("Europe/Rome"), fold=fold)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE, missed_run_at=fire)
    with chronos.session_factory() as db:
        db.get(ScheduledJob, job_id).next_run = fire + timedelta(days=1)
        db.commit()
    await chronos.replay([module.MissedRun(fire, job_id, "exit")])
    assert chronos.runs == ["exit"]


async def test_misses_of_the_repeated_hour_are_replayed_in_order(module, chronos, monkeypatch):
    """An enter at 02:50 before the clocks go back, and its exit at 02:10 after that: 20 minutes later."""
    enter_fire = datetime(2026, 10, 25, 0, 50, tzinfo=UTC)
    exit_fire = datetime(2026, 10, 25, 1, 10, tzinfo=UTC)
    now = datetime(2026, 10, 25, 1, 30, tzinfo=UTC)
    rome = {"timezone_name": "Europe/Rome"}
    chronos.add_job("exit", exit_fire, TaskType.PIPELINE_EXIT_MAINTENANCE, cron_expression="10 2 * * *", **rome)
    chronos.add_job("enter", enter_fire, cron_expression="50 2 * * *", **rome)

    class Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr(app_module, "datetime", Now)
    with chronos.session_factory() as db:
        planned = module.plan_missed_runs(db.query(ScheduledJob).all(), now)
    assert [(run.job_name, run.fire_time) for run in planned] == [("enter", enter_fire), ("exit", exit_fire)]
    await chronos.replay(chronos.start())
    assert chronos.runs == ["enter", "exit"], "an exit replayed first drops the enter"


def test_waiting_replay_follows_the_catchup_window(module):
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    fire, tomorrow = now - timedelta(hours=3, minutes=10), now + timedelta(hours=20, minutes=50)
    waiting = {"cron": "30 9 * * *", "next_run": tomorrow, "missed_run_at": fire.replace(tzinfo=None)}
    enter = make_job(1, task_type=TaskType.PIPELINE_ENTER_MAINTENANCE, **waiting)
    exit_job = make_job(2, task_type=TaskType.PIPELINE_EXIT_MAINTENANCE, **waiting)

    plan = module.plan_missed_runs([enter, exit_job], now)
    assert [(run.job_id, run.fire_time) for run in plan] == [(2, fire)]


def test_waiting_replay_and_a_later_miss_coalesce_to_the_latest(module):
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    job = make_job(cron="*/10 * * * *", next_run=now - timedelta(minutes=10), missed_run_at=now - timedelta(minutes=20))
    assert [run.fire_time for run in module.plan_missed_runs([job], now)] == [now]


@pytest.mark.parametrize("next_run", [None, datetime(2026, 6, 11, 12, 30, tzinfo=UTC)])
def test_waiting_replay_does_not_need_next_run(module, next_run):
    now = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)
    fire = now - timedelta(minutes=10)
    job = make_job(next_run=next_run, missed_run_at=fire)
    assert [run.fire_time for run in module.plan_missed_runs([job], now)] == [fire]


@pytest.fixture
def missed_reports(monkeypatch):
    """The missed runs reported to Core Hub: job id, due time and whether the run is caught up."""
    from gluesync_scheduler.services import run_events
    reports = []
    monkeypatch.setattr(run_events, "report_missed", lambda ctx, due, ran_at, catch_up, now=None: reports.append(
        (int(ctx.schedule_id), due.replace(tzinfo=UTC), catch_up)))
    return reports


async def test_only_replays_that_ran_are_reported_as_caught_up(chronos, missed_reports):
    """One left to the next start is reported by that start."""
    first, second = minutes_ago(10), minutes_ago(5)
    first_id, second_id = chronos.add_job("first", first), chronos.add_job("second", second)
    await chronos.stop_during_replay_of("first", chronos.start())
    assert missed_reports == [(first_id, first, True)]
    await chronos.replay(chronos.start())
    assert missed_reports == [(first_id, first, True), (second_id, second, True)]


async def test_a_dropped_replay_is_reported_as_missed(module, chronos, missed_reports):
    enter = minutes_ago(10)
    enter_id = chronos.add_job("enter", enter)
    exit_id = chronos.add_job("exit", datetime.now(UTC) + timedelta(hours=1), TaskType.PIPELINE_EXIT_MAINTENANCE)
    chronos.start()
    module.SchedulerService.get_instance()._execute_job(exit_id, "exit")
    assert missed_reports == [(enter_id, enter, False)]
    chronos.start()
    assert len(missed_reports) == 1


@pytest.mark.parametrize("change, replayed", EDITS)
async def test_a_miss_dropped_by_an_edit_is_not_reported(chronos, missed_reports, change, replayed):
    """Whoever changed the job cancelled the run; one that is still replayed is reported as caught up."""
    fire = minutes_ago(5)
    job_id = chronos.add_job("exit", fire, TaskType.PIPELINE_EXIT_MAINTENANCE)
    plan = chronos.start()
    edit(chronos, job_id, change)
    await chronos.replay(plan)
    assert missed_reports == ([(job_id, fire, True)] if replayed else [])


async def test_a_miss_beyond_the_window_is_reported_by_one_start(chronos, missed_reports):
    fire = minutes_ago(90)
    job_id = chronos.add_job("job", fire)
    assert chronos.start() == []
    chronos.start()
    assert missed_reports == [(job_id, fire, False)]
