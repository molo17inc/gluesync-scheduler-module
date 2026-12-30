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
import importlib.util
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import app as app_module
from gluesync_scheduler.db import database
from gluesync_scheduler.models.models import Base, ScheduledJob, TaskType
from gluesync_scheduler.models.schemas import JobUpdate
from gluesync_scheduler.services import job_service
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
    monkeypatch.setattr(service, "_still_waiting", lambda run: True)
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
    from gluesync_scheduler.core import runs_in_progress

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
        self.blocked_job = None  # the run of this job lasts until release is set
        self.started = threading.Event()
        self.release = threading.Event()

    def add_job(self, name, fire, task_type=TaskType.PIPELINE_ENTER_MAINTENANCE, **columns):
        with self.session_factory() as db:
            job = ScheduledJob(
                name=name, task_type=task_type, cron_expression=f"{fire.minute} {fire.hour} * * *",
                timezone_name="UTC", pipeline_id="p1", command="pending", cron_job_identifier=name,
                next_run=fire, **columns)
            db.add(job)
            db.commit()
            return job.id

    def execute(self, _job_service, job, manual=False, fired_at=None):
        self.runs.append(job.name)
        if job.name == self.blocked_job:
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
    monkeypatch.setattr(chain_execution_service, "execute_chain", AsyncMock())
    fake = Chronos(module, session_factory)
    monkeypatch.setattr(job_service.JobService, "_execute_job_logic",
                        lambda service, job, **kwargs: fake.execute(service, job, **kwargs))
    yield fake
    module.SchedulerService.get_instance().scheduler.remove_all_jobs()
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


@pytest.mark.parametrize("change", ["disabled", "rescheduled", "deleted"])
async def test_job_changed_during_the_job_load_is_not_replayed(chronos, monkeypatch, change):
    """The API answers during the load: the user changes the second job while the first is scheduled."""
    first_id = chronos.add_job("first", minutes_ago(10))
    second_id = chronos.add_job("second", minutes_ago(5), TaskType.PIPELINE_EXIT_MAINTENANCE)
    scheduler = app_module.scheduler_service
    create_job = scheduler.create_job

    def create_then_change(job):
        if job.id == first_id:
            with chronos.session_factory() as db:
                service = job_service.JobService(db)
                if change == "disabled":
                    service.toggle_job_status(second_id, False)
                elif change == "rescheduled":
                    service.update_job(second_id, JobUpdate(cron_expression="0 0 1 1 *"))
                else:
                    service.delete_job(second_id)
        return create_job(job)

    monkeypatch.setattr(scheduler, "create_job", create_then_change)
    assert [run.job_id for run in chronos.start()] == [first_id]
    if change != "deleted":
        assert chronos.job(second_id).missed_run_at is None
    assert (scheduler.scheduler.get_job(f"job_{second_id}") is not None) == (change == "rescheduled")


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


async def test_a_miss_beyond_the_window_is_reported_by_one_start(chronos, missed_reports):
    fire = minutes_ago(90)
    job_id = chronos.add_job("job", fire)
    assert chronos.start() == []
    chronos.start()
    assert missed_reports == [(job_id, fire, False)]
