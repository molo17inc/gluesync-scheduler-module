#!/usr/bin/env python3
"""
The weekdays of a cron expression: a job fires on the days standard cron gives (0 and 7 are Sunday),
the days next_cron_fire (croniter) shows, whatever way they are written.

APScheduler counts the weekday numbers from Monday, so `1-5` used to fire Tuesday to Saturday. The
conftest stub of the scheduler module stays in sys.modules; the real module is loaded from its file
under a private name.
"""

import asyncio
import importlib.util
import os
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core.timezone_utils import get_zone, next_cron_fire
from gluesync_scheduler.models.models import Base, ScheduledJob, TaskType
from gluesync_scheduler.models.schemas import Job
from gluesync_scheduler.services.job_service import JobService
from migrations.migrate_cron_weekdays import use_standard_cron_weekdays

SERVICE_FILE = os.path.join(
    os.path.dirname(__file__), "..", "gluesync_scheduler", "services", "scheduler_service.py"
)
UTC = timezone.utc
SUN, MON, TUE, WED, THU, FRI, SAT = range(7)
EVERY_DAY = {SUN, MON, TUE, WED, THU, FRI, SAT}

# The weekday field and the days standard cron fires on, written by hand
WEEKDAYS = [
    ("*", EVERY_DAY),
    ("0", {SUN}),
    ("7", {SUN}),
    ("1,3,5", {MON, WED, FRI}),
    ("0,7", {SUN}),
    ("1-5", {MON, TUE, WED, THU, FRI}),
    ("0-6", EVERY_DAY),
    ("1-7", EVERY_DAY),
    ("0-7", EVERY_DAY),
    ("5-7", {FRI, SAT, SUN}),
    ("5-0", {FRI, SAT, SUN}),
    ("*/2", {SUN, TUE, THU, SAT}),
    ("*/3", {SUN, WED, SAT}),
    ("1-5/2", {MON, WED, FRI}),
    ("1/2", {MON, WED, FRI, SUN}),
    ("0,2-4", {SUN, TUE, WED, THU}),
    ("1,3-5,7", {MON, WED, THU, FRI, SUN}),
    ("*,1", EVERY_DAY),
    ("mon,*", EVERY_DAY),
    ("mon", {MON}),
    ("mon-fri", {MON, TUE, WED, THU, FRI}),
    ("MON-FRI", {MON, TUE, WED, THU, FRI}),
    ("fri-sun", {FRI, SAT, SUN}),
    ("sun-tue", {SUN, MON, TUE}),
    ("mon,3-5", {MON, WED, THU, FRI}),
    ("mon/2", {MON, WED, FRI, SUN}),
]
IDS = [field for field, _ in WEEKDAYS]


@pytest.fixture(scope="module")
def module(tmp_path_factory):
    loop = asyncio.new_event_loop()

    async def _import_real_module():
        # The module starts an AsyncIOScheduler at import time, which needs a running loop
        spec = importlib.util.spec_from_file_location("_real_scheduler_service_weekdays", SERVICE_FILE)
        real = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(real)
        return real

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("CRON_LOG_DIR", str(tmp_path_factory.mktemp("cron_logs")))
        real = loop.run_until_complete(_import_real_module())
        yield real
        real.SchedulerService.get_instance().scheduler.shutdown(wait=False)
        loop.close()


def make_job(cron, day_or=True, tz="Europe/Rome"):
    return SimpleNamespace(id=1, name="job", cron_expression=cron, timezone_name=tz, day_or=day_or)


def trigger_fires(module, job, start, end):
    trigger = module._trigger_for_job(job)[0]
    fires, previous, now = [], None, start
    while (fire := trigger.get_next_fire_time(previous, now)) is not None and fire < end:
        fires.append(fire.astimezone(UTC))
        previous = now = fire
    return fires


def shown_fires(job, start, end):
    fires, now, tz = [], start - timedelta(seconds=1), get_zone(job.timezone_name)
    while (now := next_cron_fire(job.cron_expression, now, tz, day_or=job.day_or)) < end:
        fires.append(now.astimezone(UTC))
    return fires


def cron_weekday(instant, tz="Europe/Rome"):
    return instant.astimezone(get_zone(tz)).isoweekday() % 7


# Five weeks over each DST night of Europe/Rome (29 March and 25 October 2026)
START, END = datetime(2026, 3, 1, tzinfo=UTC), datetime(2026, 4, 5, tzinfo=UTC)
AUTUMN = datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 11, 5, tzinfo=UTC)


@pytest.mark.parametrize("field, days", WEEKDAYS, ids=IDS)
def test_a_job_fires_on_the_days_of_standard_cron(module, field, days):
    job = make_job(f"0 9 * * {field}")
    fires = trigger_fires(module, job, START, END)
    assert {cron_weekday(fire) for fire in fires} == days
    assert fires == shown_fires(job, START, END)


@pytest.mark.parametrize("start, end", [(START, END), AUTUMN], ids=["spring", "autumn"])
def test_a_range_fires_when_shown_over_the_dst_night(module, start, end):
    job = make_job("30 2 * * 5-7")
    assert trigger_fires(module, job, start, end) == shown_fires(job, start, end)


@pytest.mark.parametrize("day_or", [True, False])
@pytest.mark.parametrize("field", IDS)
def test_a_job_fires_when_shown_with_the_day_of_month_too(module, field, day_or):
    job = make_job(f"0 9 1-7 * {field}", day_or)
    fires = trigger_fires(module, job, START, END)
    assert fires
    assert fires == shown_fires(job, START, END)


@pytest.mark.parametrize("field", [field for field, days in WEEKDAYS if days == EVERY_DAY])
def test_all_seven_weekdays_leave_the_day_of_month_alone(module, field):
    """They are not OR-ed with it, as * is not: a job saved in either way keeps its missed run."""
    fires = trigger_fires(module, make_job(f"0 9 15 * {field}", tz="UTC"), START, END)
    assert fires == [datetime(2026, 3, 15, 9, tzinfo=UTC)]


@pytest.mark.parametrize("field, days", WEEKDAYS, ids=IDS)
def test_the_scheduler_accepts_the_job(module, field, days):
    service = module.SchedulerService.get_instance()
    job_id = service.create_job(make_job(f"0 9 * * {field}"))
    assert cron_weekday(service.scheduler.get_job(job_id).next_run_time) in days


@pytest.mark.parametrize("field", ["5#2", "mon-fri#2", "fri-", "frix", "l5", "8", "6-1", "1-5/0", "?", "r", "R(1-3)", "someday"])
def test_a_weekday_that_cannot_be_scheduled_is_refused(module, field):
    """5#2 (the second Friday) is one: croniter reads it, and as every Friday when asked for its weekdays."""
    job = make_job(f"0 9 * * {field}")
    with pytest.raises(ValueError):
        module._trigger_for_job(job)


def test_the_second_friday_as_the_readme_writes_it(module):
    fires = trigger_fires(module, make_job("0 9 8-14 * 5", day_or=False, tz="UTC"), START, END)
    assert fires == [datetime(2026, 3, 13, 9, tzinfo=UTC)]


@pytest.mark.parametrize("field, days", [
    ("fri#2", {FRI}), ("FRI#2", {FRI}), ("sun#1", {SUN}), ("mon#1,mon#3", {MON}), ("mon#1,fri#2", {MON, FRI}),
    ("fri#l", {FRI}), ("mon#22", {MON}), ("fri1", {FRI}), ("mon/0", {MON}), ("1,fri#2", {MON, FRI}),
])
def test_a_name_with_a_suffix_nobody_reads_fires_every_week_as_before(module, field, days):
    """Not what fri#2 means, but such jobs run: refusing them would stop them at the upgrade."""
    fires = trigger_fires(module, make_job(f"0 9 * * {field}"), START, END)
    assert {cron_weekday(fire) for fire in fires} == days
    assert len(fires) == 5 * len(days)


def test_the_fire_day_of_a_range_raises_no_warning(module, caplog):
    module.SchedulerService.get_instance().create_job(make_job("0 9 * * 1-5"))
    assert "WARNING: Next run date" not in caplog.text


DAY_NAMES = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"]


@pytest.mark.parametrize("field, days", WEEKDAYS, ids=IDS)
def test_schedule_days_are_the_fire_days(field, days):
    cron = f"0 9 * * {field}"
    expected = [name for number, name in enumerate(DAY_NAMES) if number in days]
    assert JobService(None)._extract_days_from_cron(cron) == expected
    answered = Job(id=1, name="job", task_type=TaskType.PIPELINE_START, cron_expression=cron, pipeline_id="p1",
                   command="pending", cron_job_identifier="job", created_at=START, updated_at=START)
    assert answered.schedule_days == expected


# ---------------------------------------------------------------------------
# Upgrade: the runs missed before it are those of the days the job had
# ---------------------------------------------------------------------------

def day(number, hour=9, minute=0):
    """An instant of the week of Sunday 7 June 2026: day 7 is the Sunday, 8 the Monday."""
    return datetime(2026, 6, number, hour, minute, tzinfo=UTC)


@pytest.fixture
def upgrade(module, tmp_path):
    """Upgrade the database of one job at `now`; returns the replays planned at `load`, and the job."""
    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}")
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)

    def _upgrade(cron, next_run, now, load=None, **columns):
        with session_factory() as db:
            db.add(ScheduledJob(**{
                "name": "job", "task_type": TaskType.PIPELINE_STOP, "cron_expression": cron, "timezone_name": "UTC",
                "pipeline_id": "p1", "command": "pending", "cron_job_identifier": "job", "next_run": next_run,
                "updated_at": day(5, 9, 1), **columns}))
            db.commit()
        use_standard_cron_weekdays(engine, now)
        with session_factory() as db:
            job = db.query(ScheduledJob).one()
            return [run.fire_time for run in module.plan_missed_runs([job], load or now)], job

    _upgrade.engine = engine
    yield _upgrade
    engine.dispose()


def test_a_fire_missed_on_an_old_day_is_replayed(upgrade):
    """1-5 fired on Saturday too: Chronos was down for it."""
    replays, job = upgrade("0 9 * * 1-5", day(13), now=day(13, 9, 10))
    assert replays == [day(13)]
    assert job.next_run.replace(tzinfo=UTC) == day(15)


def test_an_exit_from_maintenance_missed_on_an_old_day_is_replayed_whatever_its_age(upgrade):
    replays, _ = upgrade("0 9 * * 1-5", day(13), now=day(14, 20), task_type=TaskType.PIPELINE_EXIT_MAINTENANCE)
    assert replays == [day(13)]


def test_a_fire_missed_on_an_old_day_too_long_ago_is_reported(module, upgrade):
    """Not replayed after an hour, but Core Hub is told: the upgrade drops no miss on its own."""
    replays, job = upgrade("0 9 * * 1-5", day(13), now=day(14, 20))
    skipped = []
    module.plan_missed_runs([job], day(14, 20), skipped)
    assert (replays, [run.fire_time for run in skipped]) == ([], [day(13)])


@pytest.mark.parametrize("next_run", [day(5), day(6), day(8), day(9)])
def test_a_fire_the_job_never_had_is_not_replayed(upgrade, next_run):
    """1-5 did not fire on Monday, whatever the next_run stored: croniter's, or the scheduler's."""
    replays, job = upgrade("0 9 * * 1-5", next_run, now=day(8, 9, 10))
    assert replays == []
    assert job.next_run.replace(tzinfo=UTC) == day(9)


def test_an_old_day_before_the_next_run_of_an_edit_is_replayed(upgrade):
    """Edited on Friday: the stored next_run is Monday, and the scheduler fired on Saturday before it."""
    replays, _ = upgrade("0 9 * * 1-5", day(15), now=day(13, 9, 10), updated_at=day(12, 11))
    assert replays == [day(13)]


@pytest.mark.parametrize("now", [day(14, 20), day(15, 8, 59), day(15, 9, 10), day(15, 20)])
def test_an_exit_missed_before_the_next_run_of_an_edit_is_replayed(upgrade, now):
    """The same edit, whether the Monday it stored has passed or not."""
    replays, _ = upgrade("0 9 * * 1-5", day(15), now=now, updated_at=day(12, 11),
                         task_type=TaskType.PIPELINE_EXIT_MAINTENANCE)
    assert replays == [day(13)]


def test_an_old_day_before_the_edit_is_not_replayed(upgrade):
    replays, _ = upgrade("0 9 * * 1-5", day(15), now=day(13, 9, 10), updated_at=day(13, 9, 5))
    assert replays == []


def test_a_fire_both_readings_have_is_replayed_once(upgrade):
    replays, _ = upgrade("0 9 * * 1-5", day(10), now=day(10, 9, 10))
    assert replays == [day(10)]


def test_a_fire_that_ran_is_not_replayed(upgrade):
    replays, _ = upgrade("0 9 * * 1-5", day(13), now=day(13, 9, 10), last_run=day(13, 9, 1))
    assert replays == []


def test_a_fire_between_the_migration_and_the_job_load_is_replayed(upgrade):
    """The job load waits for Core Hub; Monday is a day only the new reading has."""
    replays, _ = upgrade("0 9 * * 1-5", day(9), now=day(8, 8, 59), load=day(8, 9, 5))
    assert replays == [day(8)]


@pytest.mark.parametrize("field", ["7", "5-7", "mon-fri", "0-6/8", "1-5/2"])
def test_a_job_the_scheduler_refused_has_no_run_to_replay(upgrade, field):
    replays, job = upgrade(f"0 9 * * {field}", day(5), now=day(7, 9, 10),
                           task_type=TaskType.PIPELINE_EXIT_MAINTENANCE)
    assert replays == []
    assert job.next_run.replace(tzinfo=UTC) > day(7, 9, 10)


@pytest.mark.parametrize("field, line", [
    ("1-5", "(mon,tue,wed,thu,fri), before this version on tue,wed,thu,fri,sat;"),
    ("5-7", "(sun,fri,sat), before this version on none: the scheduler refused it;"),
])
def test_the_log_tells_the_old_and_the_new_days(upgrade, caplog, field, line):
    upgrade(f"0 9 * * {field}", day(13), now=day(12))
    assert line in caplog.text


def test_the_day_of_month_counts_for_the_old_days_too(upgrade):
    """Monday 8 June is a day of month of the job, OR-ed with the weekdays."""
    assert upgrade("0 9 8 * 1-5", day(8), now=day(8, 9, 10))[0] == [day(8)]


@pytest.mark.parametrize("field", ["fri#2", "fri#l", "fri1"])
def test_a_missed_exit_on_a_name_with_a_suffix_is_still_replayed(upgrade, field):
    replays, job = upgrade(f"0 9 * * {field}", day(5), now=day(5, 9, 10), updated_at=day(1),
                           task_type=TaskType.PIPELINE_EXIT_MAINTENANCE)
    assert replays == [day(5)]
    assert job.next_run.replace(tzinfo=UTC) == day(5)


@pytest.mark.parametrize("columns", [
    {"cron": "0 9 * * 1,3,5"}, {"cron": "0 9 * * fri#2"}, {"cron": "0 9 * * 0-6"}, {"cron": "0 9 * * *,1"}, {"cron": "0 9 * * *"}, {"cron": "0 9 * * mon"}, {"cron": "0 9 * * 9-1"},
], ids=lambda columns: columns["cron"])
def test_the_other_jobs_are_left_as_they_are(upgrade, caplog, columns):
    _, job = upgrade(next_run=day(5), now=day(8, 9, 10), **columns)
    assert (job.next_run.replace(tzinfo=UTC), job.missed_run_at) == (day(5), None)
    assert "now fires on" not in caplog.text


def test_a_disabled_job_shows_its_new_next_run_and_replays_nothing(upgrade):
    _, job = upgrade("0 9 * * 1-5", day(13), now=day(13, 9, 10), enabled=False)
    assert (job.next_run.replace(tzinfo=UTC), job.missed_run_at) == (day(15), None)


def test_the_migration_runs_once(upgrade):
    """The next start must not read again with the old days a next_run stored with the new ones."""
    upgrade("0 9 * * 1-5", day(13), now=day(12))
    sessions = sessionmaker(bind=upgrade.engine)
    with sessions() as db:
        db.query(ScheduledJob).one().next_run = day(15)
        db.commit()
    use_standard_cron_weekdays(upgrade.engine, day(15, 9, 10))
    with sessions() as db:
        assert db.query(ScheduledJob).one().next_run.replace(tzinfo=UTC) == day(15)
