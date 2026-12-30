#!/usr/bin/env python3
"""
Migration: move the jobs whose weekdays were misread to the days of standard cron.

APScheduler counts the weekday numbers from Monday. Chronos used to translate only the single
numbers 0-6, so `1-5` fired Tuesday to Saturday, and the scheduler refused `7`, `5-7` or `mon-fri`
in a job saved by an edit, which never fired. Now they all fire on the days of standard cron.

The catch-up at startup looks for the runs missed since the stored next_run, with the days the
job has now. For the time before the upgrade that is wrong both ways: it would replay a fire that
was never scheduled, and lose one that was. So this migration, once, works out the missed run of
these jobs with the days they had, leaves it in missed_run_at for the catch-up, and sets next_run
to the first fire from now on with the days they have now.

Completion is recorded in the settings table (key cron_weekdays_standard), in the same transaction.
"""

import logging
import re
from datetime import datetime, timedelta, timezone

from apscheduler.triggers.combining import OrTrigger
from apscheduler.triggers.cron import CronTrigger
from croniter import croniter
from sqlalchemy import text

from gluesync_scheduler.core.cron_weekdays import cron_weekday_names
from gluesync_scheduler.core.timezone_utils import firing_timezone_name, get_zone

logger = logging.getLogger(__name__)

MARKER_KEY = "cron_weekdays_standard"
_SQLITE_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
_OLD_NAMES = {"0": "sun", "1": "mon", "2": "tue", "3": "wed", "4": "thu", "5": "fri", "6": "sat"}
# The weekdays that always fired on the right days: *, and lists of single numbers and names
_READ_RIGHT = re.compile(r"\*|([0-6]|[a-z]{3})(,([0-6]|[a-z]{3}))*", re.IGNORECASE)
_NUMBER_RANGE = re.compile(r"\d+-\d+")
# The window of the catch-up, and its bound on the fires it steps through
_GRACE = timedelta(hours=1)
_MAX_SCAN = 5000


def _old_day_of_week(field):
    """The weekday field as Chronos gave it to APScheduler; ValueError when it refused the job before that."""
    parts = field.split(",")
    for part in parts:
        if "-" in part and not _NUMBER_RANGE.fullmatch(part):
            raise ValueError(f"'{part}' was refused")
    return ",".join(_OLD_NAMES.get(part, part) for part in parts)


def _old_days(field):
    """The days the job fired on, for the log."""
    try:
        trigger = CronTrigger(day_of_week=_old_day_of_week(field), hour=0, minute=0, timezone=timezone.utc)
    except ValueError:
        return "none: the scheduler refused it"
    week = [datetime(2026, 2, 1 + day, tzinfo=timezone.utc) for day in range(7)]  # from a Sunday on
    return ",".join(day.strftime("%a").lower() for day in week if trigger.get_next_fire_time(None, day) == day)


def _new_day_of_week(field):
    return ",".join(name[:3] for name in cron_weekday_names(field))


def _days_are_or_ed(cron, day_or):
    if not day_or:
        return False
    try:
        expanded = croniter(cron).expanded
    except ValueError:
        return False
    return expanded[2][0] != "*" and expanded[4][0] != "*"


def _trigger(cron, day_of_week, day_or, tz):
    minute, hour, day, month, _ = cron.split()
    common = {"minute": minute, "hour": hour, "month": month, "timezone": tz}
    if not _days_are_or_ed(cron, day_or):
        return CronTrigger(day=day, day_of_week=day_of_week, **common)
    return OrTrigger([CronTrigger(day=day, **common), CronTrigger(day_of_week=day_of_week, **common)])


def _latest_fire(trigger, start, now):
    """The latest fire in [start, now], or None."""
    latest, previous = None, start - timedelta(microseconds=1)
    for _ in range(_MAX_SCAN):
        fire = trigger.get_next_fire_time(previous, now)
        if fire is None or fire > now:
            break
        latest = previous = fire
    return latest


def _stored_utc(value):
    return datetime.fromisoformat(str(value)).replace(tzinfo=timezone.utc) if value else None


def _missed_with_old_days(job, tz, now):
    """The latest fire that was due with the old days and did not run, or None."""
    start, last_run = _stored_utc(job.next_run), _stored_utc(job.last_run)
    if not job.enabled or start is None:
        return None
    if start > now:
        # The next_run stored by a create or an edit already had the new days: an old one may have passed
        # before it. Every write of Chronos to the job, its runs included, moved updated_at
        start = _stored_utc(job.updated_at)
    try:
        day_of_week = _old_day_of_week(job.cron_expression.split()[4])
        trigger = _trigger(job.cron_expression, day_of_week, job.day_or, tz)
    except ValueError:
        return None  # the scheduler refused the job: it never fired
    # A job that fires every minute is looked at from the last hour on, before the whole outage
    missed = _latest_fire(trigger, max(start, now - _GRACE), now) or _latest_fire(trigger, start, now)
    if missed is None or (last_run is not None and missed <= last_run):
        return None
    return missed


def _move_job(conn, job, now):
    tz = get_zone(firing_timezone_name(job.timezone_name))
    new_trigger = _trigger(job.cron_expression, _new_day_of_week(job.cron_expression.split()[4]), job.day_or, tz)
    next_run = new_trigger.get_next_fire_time(None, now)
    missed = _missed_with_old_days(job, tz, now) or _stored_utc(job.missed_run_at)
    conn.execute(
        text("UPDATE scheduled_jobs SET next_run = :next_run, missed_run_at = :missed WHERE id = :id"),
        {"next_run": _utc_text(next_run), "missed": _utc_text(missed), "id": job.id},
    )
    logger.warning("Job %s: '%s' now fires on the days of standard cron (%s), before this version on %s; "
                   "next run %s, missed run %s", job.id, job.cron_expression,
                   _new_day_of_week(job.cron_expression.split()[4]), _old_days(job.cron_expression.split()[4]),
                   next_run, missed)


def _utc_text(value):
    return value.astimezone(timezone.utc).strftime(_SQLITE_FORMAT) if value else None


def _move_jobs(conn, now):
    jobs = conn.execute(text(
        "SELECT id, cron_expression, timezone_name, day_or, enabled, updated_at, next_run, last_run, "
        "missed_run_at "
        "FROM scheduled_jobs"
    )).fetchall()
    for job in jobs:
        fields = (job.cron_expression or "").split()
        if len(fields) != 5 or _READ_RIGHT.fullmatch(fields[4]):
            continue
        try:
            _move_job(conn, job, now)
        except Exception:
            logger.warning("Job %s: next run kept as stored, cannot read '%s'",
                           job.id, job.cron_expression, exc_info=True)


def use_standard_cron_weekdays(engine, now=None):
    """Work out the missed and next runs of the jobs whose weekdays were misread, once."""
    now = now or datetime.now(timezone.utc)
    with engine.begin() as conn:
        tables = {row[0] for row in conn.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))}
        if "settings" not in tables:
            logger.warning("Settings table does not exist, cannot record %s: skipping", MARKER_KEY)
            return
        if conn.execute(text("SELECT count(*) FROM settings WHERE key = :key"), {"key": MARKER_KEY}).scalar():
            logger.info("Weekdays already read as standard cron, skipping")
            return
        if "scheduled_jobs" in tables:
            _move_jobs(conn, now)
        conn.execute(
            text(
                "INSERT INTO settings (key, value, description, created_at, updated_at) "
                "VALUES (:key, :now, :description, :now, :now)"
            ),
            {
                "key": MARKER_KEY,
                "description": "Jobs with weekday ranges and steps were moved to the days of standard cron "
                               "(internal marker)",
                "now": _utc_text(now),
            },
        )
