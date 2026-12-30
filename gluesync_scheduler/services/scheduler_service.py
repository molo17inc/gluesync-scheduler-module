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
"""

import asyncio
import logging
import os
import sys
import time
from typing import Dict, Iterable, List, NamedTuple, Optional, Set
from datetime import datetime, timezone, timedelta
from apscheduler.events import EVENT_JOB_MISSED
from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.combining import OrTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.executors.asyncio import AsyncIOExecutor
from apscheduler.jobstores.memory import MemoryJobStore
from croniter import croniter
from sqlalchemy.orm import Session

from gluesync_scheduler.core import metrics as chronos_metrics
from gluesync_scheduler.core.cron_weekdays import cron_weekday_names
from gluesync_scheduler.core.job_changes import catch_up_ended, job_changes
from gluesync_scheduler.models.models import NO_MISSED_RUN, ScheduledJob, TaskType
from gluesync_scheduler.core.runs_in_progress import job_runs_in_progress, track_job_run, track_run
from gluesync_scheduler.core.stop_signal import RunLeftToNextStart, is_stopping
from gluesync_scheduler.core.timezone_utils import firing_timezone_name, get_env_timezone, get_zone
from gluesync_scheduler.services.pipeline_changes import PipelineChanges, changes_of, may_be_undone

logger = logging.getLogger(__name__)

_WILDCARD = "*"

# How late a fire time may still run: APScheduler's misfire grace, and the window in which
# a run missed while Chronos was down is replayed at startup
MISFIRE_GRACE_SECONDS = 3600

# Upper bound on fire times stepped through when looking for a job's latest missed fire
_MAX_CATCHUP_SCAN = 5000


def _day_or_applies(job: ScheduledJob) -> bool:
    """True when day-of-month and day-of-week must be OR-ed (standard cron) for this job."""
    if getattr(job, 'day_or', None) is False:
        return False
    try:
        expanded = croniter(job.cron_expression).expanded
    except ValueError:
        return False
    return expanded[2][0] != _WILDCARD and expanded[4][0] != _WILDCARD


def _build_trigger(use_or, minute, hour, day, month, day_of_week, tz):
    """Build the APScheduler trigger: a CronTrigger (AND) or two OR-ed CronTriggers on the day fields."""
    common = {'minute': minute, 'hour': hour, 'month': month, 'timezone': tz}
    if not use_or:
        return CronTrigger(day=day, day_of_week=day_of_week, **common)
    return OrTrigger([
        CronTrigger(day=day, day_of_week=_WILDCARD, **common),
        CronTrigger(day=_WILDCARD, day_of_week=day_of_week, **common),
    ])


# Python weekday() (0=Monday) to the APScheduler day abbreviation
_PYTHON_WEEKDAY_TO_APSCHEDULER = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


def _to_apscheduler_day_of_week(day_of_week: str) -> str:
    """The weekday field for APScheduler: day names, since it counts the numbers from Monday."""
    days = cron_weekday_names(day_of_week)
    if len(days) == 7:
        return _WILDCARD
    return ','.join(day[:3] for day in days)


def _log_next_run(next_run: datetime, cron_dow: str, use_or: bool, tz) -> None:
    """Log the calculated next run and warn when its weekday does not match the schedule."""
    if next_run.tzinfo != tz:
        next_run = next_run.astimezone(tz)

    weekday_name = next_run.strftime("%A").lower()
    # Convert to cron weekday where 0 is Sunday, 6 is Saturday
    cron_weekday = (next_run.weekday() + 1) % 7
    logger.info(f"Next scheduled run will be: {next_run.strftime('%Y-%m-%d %H:%M:%S %z')} which is a {weekday_name}")
    logger.info(f"Weekday validation - Cron format: {cron_dow}, Actual date weekday: {cron_weekday}")

    actual_day = _PYTHON_WEEKDAY_TO_APSCHEDULER[next_run.weekday()]
    if not use_or and cron_dow != _WILDCARD and actual_day not in cron_dow.split(','):
        logger.warning(f"WARNING: Next run date {next_run.strftime('%Y-%m-%d')} is a {weekday_name} ({actual_day}), but job is configured to run on weekdays: {cron_dow}. This may indicate a timezone issue or that the next valid run time is in a future week.")


def _validate_next_run(trigger, job_id: str, cron_expression: str, cron_dow: str, use_or: bool, tz) -> None:
    """Compute the trigger's next fire time (for validation) and log it."""
    next_run = trigger.get_next_fire_time(None, datetime.now(tz))
    if next_run:
        _log_next_run(next_run, cron_dow, use_or, tz)
    else:
        logger.warning(f"Could not determine next run time for job {job_id} with cron expression {cron_expression}")


def _trigger_for_job(job: ScheduledJob):
    """Build the job's trigger; returns (trigger, apscheduler day_of_week, day-OR flag, timezone)."""
    cron_parts = job.cron_expression.split()
    if len(cron_parts) != 5:
        raise ValueError(f"Invalid cron expression: {job.cron_expression}")
    minute, hour, day, month, day_of_week = cron_parts
    cron_dow = _to_apscheduler_day_of_week(day_of_week)
    tz = get_zone(firing_timezone_name(job.timezone_name))
    use_or = _day_or_applies(job)
    return _build_trigger(use_or, minute, hour, day, month, cron_dow, tz), cron_dow, use_or, tz


def _as_utc(value: Optional[datetime]) -> Optional[datetime]:
    """Aware datetime for a DB value: naive datetimes (SQLite) are UTC."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _scan_fires(trigger, start: datetime, now: datetime) -> Optional[datetime]:
    """Latest fire time of the trigger in [start, now] (None if there is none), stepping through them."""
    latest = None
    previous = start - timedelta(microseconds=1)
    for _ in range(_MAX_CATCHUP_SCAN):
        fire = trigger.get_next_fire_time(previous, now)
        if fire is None or fire > now:
            break
        latest = previous = fire
    return latest


def latest_missed_fire(trigger, next_run: Optional[datetime], last_run: Optional[datetime],
                       now: datetime) -> Optional[datetime]:
    """
    The latest fire time of the trigger that was due (next_run <= now) and never ran (after last_run).

    The persisted next_run is the evidence that a fire was due; several missed fires coalesce
    into the latest one. Returns None when nothing was missed.

    In UTC, since the fire times of several jobs are compared: Python compares two times of the same time
    zone by their wall clock, so 02:10 after the clocks went back would come before 02:50 before that.
    """
    next_run, last_run, now = _as_utc(next_run), _as_utc(last_run), _as_utc(now)
    if next_run is None or next_run > now:
        return None

    # Only fires within the grace window are replayed, except for maintenance exit (see
    # plan_missed_runs): when next_run is older, start there (cheap for jobs that fire every
    # minute) and fall back to the full scan for the old miss
    recent_start = now - timedelta(seconds=MISFIRE_GRACE_SECONDS)
    missed = None
    if next_run < recent_start:
        missed = _scan_fires(trigger, recent_start, now)
    if missed is None:
        missed = _scan_fires(trigger, next_run, now)

    if missed is None or (last_run is not None and missed <= last_run):
        return None
    return missed.astimezone(timezone.utc)


class MissedRun(NamedTuple):
    """A scheduled fire time that passed while Chronos was down and is to be replayed."""
    fire_time: datetime
    job_id: int
    job_name: str
    sent_again: bool = False  # it ran then, and an older replay may have undone it

    def __str__(self) -> str:
        how = ", which ran at" if self.sent_again else " missed at"
        return f"job {self.job_id} '{self.job_name}'{how} {self.fire_time.isoformat()}"


# What plan_missed_runs logs, by MissedRun.sent_again
_SKIPPED = {
    False: "Skipping missed run of job %s '%s' due at %s: %ss ago, beyond the %ss catch-up window",
    True: "Not sending again job %s '%s', which ran at %s: %ss ago, beyond the %ss catch-up window",
}
_PLANNED = {
    False: "Job %s '%s' missed its run due at %s: will be replayed",
    True: "Job %s '%s', which ran at %s, will be sent again: an older replay may have undone it",
}


def _fire_to_replay(job: ScheduledJob, now: datetime) -> Optional[datetime]:
    """
    The latest fire time of the job that never ran: one that passed since the persisted next_run, or
    missed_run_at, which waits for its replay since an earlier start or since a run before the job load
    (see miss_to_keep). A last_run after missed_run_at does not count: a run by hand or by the job runner
    leaves both.
    Also a run that took place and that an older replay has undone since: it is to be sent again.
    """
    missed = latest_missed_fire(_trigger_for_job(job)[0], job.next_run, job.last_run, now)
    waiting = None if job.missed_run_succeeded and not job.missed_run_undone else _as_utc(job.missed_run_at)
    return max((fire for fire in (missed, waiting) if fire is not None), default=None)


def _is_sent_again(job: ScheduledJob, fire_time: datetime) -> bool:
    """Whether the job ran at this time, and a stop came before it was sent again after an older replay."""
    return bool(job.missed_run_undone) and fire_time == _as_utc(job.missed_run_at)


def plan_missed_runs(jobs: Iterable[ScheduledJob], now: Optional[datetime] = None,
                     skipped: Optional[List[MissedRun]] = None) -> List[MissedRun]:
    """
    The runs to replay at startup: for each job its latest missed fire time when it is within
    MISFIRE_GRACE_SECONDS, ordered by fire time across jobs. Older misses are only logged,
    except for pipeline_exit_maintenance jobs, which are replayed whatever the age. The older misses
    are appended to skipped when it is given (reported as missed runs, GS-1495, unless the job ran then).
    """
    now = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    plan: List[MissedRun] = []
    for job in jobs:
        try:
            missed = _fire_to_replay(job, now)
            if missed is None:
                continue
            run = MissedRun(missed, job.id, job.name, _is_sent_again(job, missed))
            age = (now - missed).total_seconds()
            if age > MISFIRE_GRACE_SECONDS:
                # A skipped exit leaves the pipeline in maintenance indefinitely, while running
                # it late only restores the normal state
                if getattr(job, 'task_type', None) != TaskType.PIPELINE_EXIT_MAINTENANCE:
                    logger.warning(_SKIPPED[run.sent_again], job.id, job.name, missed.isoformat(), int(age),
                                   MISFIRE_GRACE_SECONDS)
                    if skipped is not None:
                        skipped.append(run)
                    continue
                logger.warning(
                    f"Job {job.id} '{job.name}' (exit maintenance) missed its run due at {missed.isoformat()}, "
                    f"{int(age)}s ago: the {MISFIRE_GRACE_SECONDS}s catch-up window is waived")
            logger.info(_PLANNED[run.sent_again], job.id, job.name, missed.isoformat())
            plan.append(run)
        except Exception as e:
            logger.exception(f"Could not work out the missed run of job {job.id} '{job.name}': {e}")
    plan.sort(key=lambda run: run.fire_time)
    return plan


class SchedulerService:
    """Service for managing scheduled jobs using APScheduler"""
    
    _instance = None
    
    @classmethod
    def get_instance(cls):
        """Get the singleton instance"""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance
    
    def __init__(self):
        """Initialize the scheduler service"""
        if SchedulerService._instance is not None:
            raise Exception("This class is a singleton. Use get_instance() instead.")
        
        try:
            # Create log directory if it doesn't exist
            cron_log_dir = os.getenv('CRON_LOG_DIR', './logs')
            os.makedirs(cron_log_dir, exist_ok=True)
            
            # When this process scheduled each job for the first time, see miss_to_keep
            self._scheduled_since: Dict[int, datetime] = {}

            # Initialize the scheduler
            self.scheduler = AsyncIOScheduler(
                jobstores={
                    'default': MemoryJobStore()
                },
                job_defaults={
                    'coalesce': True,
                    'max_instances': 1,
                    'misfire_grace_time': MISFIRE_GRACE_SECONDS,
                },
                timezone=get_env_timezone('UTC')
            )
            
            # Start the scheduler
            self.scheduler.add_listener(self._on_job_missed, EVENT_JOB_MISSED)
            self.scheduler.start()
            logger.info("APScheduler initialized and started")
            
        except Exception as e:
            logger.error(f"Error initializing scheduler: {str(e)}")
            raise RuntimeError(f"Error initializing scheduler: {str(e)}")
    
    def create_job(self, job: ScheduledJob, after: Optional[datetime] = None) -> str:
        """
        Create a new scheduled job
        
        Args:
            job: The scheduled job to create
            after: Schedule the fires later than this time, one that has just passed included (default: now)
            
        Returns:
            The job ID
            
        Raises:
            RuntimeError: If there's an error creating the job
        """
        try:
            # Parse the cron expression
            cron_parts = job.cron_expression.split()
            if len(cron_parts) != 5:
                raise ValueError(f"Invalid cron expression: {job.cron_expression}")
            
            minute, hour, day, month, day_of_week = cron_parts
            
            # Log the cron component values for debugging
            logger.info(f"Cron components - minute: {minute}, hour: {hour}, day: {day}, month: {month}, day_of_week: {day_of_week}")
            
            # Create the job in the scheduler
            job_id = f"job_{job.id}"

            trigger, cron_dow, use_or, tz = _trigger_for_job(job)
            logger.info("Job will run on these days: %s", cron_dow)
            logger.info(f"Using timezone {tz.key} for job {job_id}")
            
            _validate_next_run(trigger, job_id, job.cron_expression, cron_dow, use_or, tz)
            self._add_job_to_scheduler(job, job_id, trigger, after or datetime.now(timezone.utc))
            
            logger.info(f"Created scheduled job: {job_id} with expression: {job.cron_expression}")
            return job_id
            
        except Exception as e:
            logger.exception(f"Error creating scheduled job: {str(e)}")
            raise RuntimeError(f"Error creating scheduled job: {str(e)}") from e

    def _add_job_to_scheduler(self, job: ScheduledJob, job_id: str, trigger, after: datetime) -> None:
        """Add the job to the scheduler; its first run is the first fire time of the trigger later than after."""
        self._scheduled_since.setdefault(job.id, after)
        self.scheduler.add_job(
            self._execute_job,
            trigger=trigger,
            # The trigger returns a fire at the very time it is given, which plan_missed_runs counts as missed
            next_run_time=trigger.get_next_fire_time(None, after + timedelta(microseconds=1)),
            id=job_id,
            replace_existing=True,
            args=[job.id, job.name],
            misfire_grace_time=MISFIRE_GRACE_SECONDS,   # Allow misfires up to an hour
            coalesce=True,             # Only run once if multiple executions are missed
            max_instances=1            # Avoid overlapping executions of the same job
        )
    
    def update_job(self, job: ScheduledJob) -> str:
        """
        Update an existing scheduled job
        
        Args:
            job: The scheduled job to update
            
        Returns:
            The job ID
            
        Raises:
            RuntimeError: If there's an error updating the job
        """
        try:
            # Log more details about the job we're updating for debugging
            logger.info(f"Updating scheduled job for job_id={job.id} with cron_expression={job.cron_expression}")
            if hasattr(job, 'timezone_name') and job.timezone_name:
                logger.info(f"Job timezone: {job.timezone_name}")
            
            # Remove the existing job
            self.remove_job(job.id)
            
            # Create a new job with the updated settings
            job_id = self.create_job(job)
            logger.info(f"Job updated successfully with scheduler ID: {job_id}")
            return job_id
            
        except Exception as e:
            logger.error(f"Error updating scheduled job: {str(e)}")
            raise RuntimeError(f"Error updating scheduled job: {str(e)}")
    
    def keep_job(self, job: ScheduledJob) -> str:
        """
        Schedule a job whose schedule did not change, unless it is scheduled already; returns the job ID.

        Creating it again would move it to the fire after now, and drop one that is due but not started
        yet: the job load holds the event loop the scheduler fires on.
        """
        job_id = f"job_{job.id}"
        try:
            self.scheduler.modify_job(job_id, args=[job.id, job.name])
            return job_id
        except JobLookupError:
            return self.create_job(job)

    def next_fire_time(self, job_id: int) -> Optional[datetime]:
        """When the scheduler fires the job next, or None when it is not scheduled."""
        scheduled = self.scheduler.get_job(f"job_{job_id}")
        return scheduled.next_run_time if scheduled is not None else None

    def miss_to_keep(self, job: ScheduledJob, started: datetime, next_run: Optional[datetime],
                     last_run: Optional[datetime]) -> Optional[datetime]:
        """
        The missed fire that only the stored next_run and last_run tell, and that the outcome of a run hides.

        started is when that run started. Only a fire from before this process scheduled the job was missed
        while Chronos was down: the scheduler has run, or skipped, the later ones. After the job load there is
        none, since next_run is then later than that.
        """
        until = min(started, self._scheduled_since.get(job.id, started))
        return latest_missed_fire(_trigger_for_job(job)[0], next_run, last_run, until)

    def remove_job(self, job_id: int) -> None:
        """
        Remove a scheduled job
        
        Args:
            job_id: The ID of the job to remove
            
        Raises:
            RuntimeError: If there's an error removing the job
        """
        try:
            # Remove the job from the scheduler
            scheduler_job_id = f"job_{job_id}"
            
            # Check if the job exists
            if self.scheduler.get_job(scheduler_job_id):
                self.scheduler.remove_job(scheduler_job_id)
                logger.info(f"Removed scheduled job: {scheduler_job_id}")
            
        except Exception as e:
            logger.error(f"Error removing scheduled job: {str(e)}")
            raise RuntimeError(f"Error removing scheduled job: {str(e)}")
    
    async def run_missed(self, plan: List[MissedRun]) -> None:
        """
        Replay the missed runs one after the other, oldest first; a failing run does not stop the rest.

        A stop does: the runs not started keep their missed_run_at, and the next start replays them.
        """
        loop = asyncio.get_running_loop()
        waiting = list(plan)
        sent_again: Set[int] = set()
        while waiting:
            run = waiting.pop(0)
            undone: List[MissedRun] = []
            try:
                # _replay is blocking, keep the loop free
                if not await loop.run_in_executor(None, self._replay, run, undone, waiting, sent_again):
                    logger.info("Chronos is stopping: the missed runs not replayed yet are left to the next start")
                    return
            except Exception as e:
                logger.exception(f"Replay of missed run of job {run.job_id} '{run.job_name}' failed: {e}")
            waiting = sorted(waiting + undone, key=lambda again: again.fire_time)
        await loop.run_in_executor(None, self.forget_settled_runs)

    def _replay(self, run: MissedRun, undone: List[MissedRun], waiting: List[MissedRun], sent_again: Set[int]) -> bool:
        """
        Replay one missed run, unless the plan is out of date for its job.

        It adds to undone the later runs to send again after it, since it may undo what they did. waiting are the
        next ones, and sent_again the jobs that this catch-up has sent again, to which it adds this one.

        Returns False, leaving it to the next start, when Chronos is stopping.
        """
        self._wait_for_runs_before(run)
        if is_stopping():
            return False
        if not self._still_waiting(run):
            logger.warning("Job %s '%s' is not replayed for its run due at %s: since the start it was changed, or "
                           "a later run took its place", run.job_id, run.job_name, run.fire_time.isoformat())
            return True
        from gluesync_scheduler.core.run_context import run_with
        from gluesync_scheduler.services.run_events import catch_up_placeholder

        logger.info("Replaying run of %s", run)
        if run.sent_again:
            sent_again.add(run.job_id)
        ran = True  # a run that raises counts too
        try:
            undone += self._mark_undone_by(run, sent_again)
            # The replay is the run of the missed fire: reported missed (catch-up), then started. One sent again was
            # not missed
            context = None if run.sent_again else catch_up_placeholder(run.job_id, run.fire_time)
            ran = run_with(context, self._execute_job, run.job_id, run.job_name, run.fire_time)
        finally:
            if ran:
                if not run.sent_again:
                    chronos_metrics.record_missed_run_replayed()
                # In this thread, which goes on when a stop cancels run_missed
                self._forget_missed_run(run)
                if undone or any(other.sent_again for other in waiting):
                    # A job to be sent again that ran meanwhile is noted under its new time: keep it, and the order.
                    # Else a run that began after this replay was sent is the last one, and is not sent twice
                    undone += self._mark_undone_by(run, sent_again)
            else:
                self._unmark_undone(undone)
        return ran

    def missed_fire(self, job: ScheduledJob, now: datetime) -> Optional[datetime]:
        """The latest fire time of the job that was due and never ran, if any, which the job load would find. Not
        what an earlier start left waiting in missed_run_at."""
        try:
            return latest_missed_fire(_trigger_for_job(job)[0], job.next_run, job.last_run, now)
        except Exception:
            logger.exception("Could not work out the missed run of job %s '%s'", job.id, job.name)
            return None  # as in plan_missed_runs: it is not replayed

    def _wait_for_runs_before(self, run: MissedRun) -> None:
        """
        Wait for the runs in progress of the job, and of the jobs that change a pipeline it changes, with their
        chained events.

        The first may be the missed run itself. The others are newer than the replay, which would undo them:
        when they succeed they drop it, or note that they are to be sent again after it (see JobService.run_job).
        Runs that begin during the wait are not waited for: those of a frequent job could follow each other forever.
        """
        wait_began = time.monotonic()
        changes = self._changes_of(run.job_id)
        waited_for = None
        # A replay that is not needed any more does not hold back the next ones
        while not is_stopping() and self._still_waiting(run):
            ahead = next((other for other in job_runs_in_progress() if other.began <= wait_began and (
                other.job_id == run.job_id or may_be_undone(self._changes_of(other.job_id), changes))), None)
            if ahead is None:
                return
            if ahead.job_id != waited_for:
                waited_for = ahead.job_id
                logger.info("The replay of %s waits for the run in progress of job %s, or its chained events",
                            run, waited_for)
            ahead.ended.wait(1)  # then look again: a stop does not wait for a long chain

    def _still_waiting(self, run: MissedRun) -> bool:
        """
        Whether the stored job still has this run to replay.

        The job load moves the evidence from next_run to missed_run_at in one commit. When that commit
        failed, next_run is still due. A new schedule, or enabling the job again, removes both. A later
        run removes missed_run_at when it makes the replay out of date (see JobService.run_job); last_run
        does not tell, since a run by hand of the same job keeps its replay.
        """
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with SessionLocal() as db:
                job = db.get(ScheduledJob, run.job_id)
                if job is None or not job.enabled:
                    return False
                waiting, next_run = _as_utc(job.missed_run_at), _as_utc(job.next_run)
        except Exception:
            logger.exception("Could not read job %s again before its replay: replaying it", run.job_id)
            return True
        # In UTC: a wall time repeated on a DST night never equals an instant of another time zone
        fire_time = run.fire_time.astimezone(timezone.utc)
        return waiting == fire_time or (next_run is not None and next_run <= fire_time)

    def _mark_undone_by(self, run: MissedRun, sent_again: Set[int]) -> List[MissedRun]:
        """
        The later runs that succeeded and that this replay may undo.

        The database tells from here on that they are to be sent again: a stop may come before they are.

        A job sent again leaves out the jobs of sent_again: two jobs that fire meanwhile could have each other
        sent again forever. A missed run does not, since there are only so many of them.
        """
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with job_changes, SessionLocal() as db:  # not while a run stores its outcome
                changes = changes_of(db, run.job_id)
                undone = [job for job in db.query(ScheduledJob).filter(
                    ScheduledJob.enabled.is_(True), ScheduledJob.missed_run_succeeded.is_(True),
                    ScheduledJob.missed_run_undone.is_(None), ScheduledJob.missed_run_at > run.fire_time,
                    ScheduledJob.id.not_in({run.job_id} | (sent_again if run.sent_again else set())),
                ) if may_be_undone(changes_of(db, job.id), changes)]
                again = [MissedRun(_as_utc(job.missed_run_at), job.id, job.name, True) for job in undone]
                for job in undone:
                    logger.info("Job %s '%s' has run, and will be sent again after the replay of job %s '%s', which "
                                "may undo it", job.id, job.name, run.job_id, run.job_name)
                    job.missed_run_undone = True
                db.commit()
                return again
        except Exception:
            logger.exception("Could not look for the jobs that the replay of job %s undoes", run.job_id)
            return []

    def _unmark_undone(self, undone: List[MissedRun]) -> None:
        """Take back _mark_undone_by: a stop came before the replay was sent, and the next start may not send it."""
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with job_changes, SessionLocal() as db:
                for run in undone:
                    db.query(ScheduledJob).filter(
                        ScheduledJob.id == run.job_id, ScheduledJob.missed_run_at == run.fire_time,
                    ).update({"missed_run_undone": None}, synchronize_session=False)
                db.commit()
        except Exception:
            logger.exception("Could not note again that jobs %s have run", [run.job_id for run in undone])

    def forget_settled_runs(self) -> None:
        """Clear the missed_run_at of the runs that succeeded, once no older replay is left to undo them."""
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with job_changes, SessionLocal() as db:  # no run stores such a note after this
                catch_up_ended.set()
                db.query(ScheduledJob).filter(
                    ScheduledJob.missed_run_succeeded.is_(True), ScheduledJob.missed_run_undone.is_(None),
                ).update(NO_MISSED_RUN, synchronize_session=False)
                db.commit()
        except Exception:
            logger.exception("Could not clear the missed runs that need no replay")

    def _changes_of(self, job_id: int) -> PipelineChanges:
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with SessionLocal() as db:
                return changes_of(db, job_id)
        except Exception:
            logger.exception("Could not open the database for what job %s changes: it may change any pipeline", job_id)
            return None

    def _forget_missed_run(self, run: MissedRun) -> None:
        """Clear the missed_run_at of a run that was replayed, also when it raised before it was recorded."""
        from gluesync_scheduler.db.database import SessionLocal  # opens the database, see dr_guard

        try:
            with SessionLocal() as db:
                # Not a later run of the job, noted during the replay to be sent again
                db.query(ScheduledJob).filter(
                    ScheduledJob.id == run.job_id, ScheduledJob.missed_run_at <= run.fire_time,
                ).update(NO_MISSED_RUN, synchronize_session=False)
                db.commit()
        except Exception:
            logger.exception("Could not clear the missed run of job %s", run.job_id)

    @staticmethod
    def _on_job_missed(event) -> None:
        """A fire APScheduler skipped (over MISFIRE_GRACE_SECONDS late): reported as a missed run (GS-1495)."""
        try:
            job_id = int(str(event.job_id).removeprefix("job_"))
        except ValueError:
            logger.warning("Missed fire of unknown scheduler job %s", event.job_id)
            return
        logger.warning("Job %s missed its run due at %s: beyond the %ss misfire grace time",
                       job_id, event.scheduled_run_time, MISFIRE_GRACE_SECONDS)
        from gluesync_scheduler.services.run_events import report_missed_fire
        report_missed_fire(job_id, event.scheduled_run_time)

    def _execute_job(self, job_id: int, job_name: str, due: Optional[datetime] = None) -> bool:
        """
        Execute a job
        
        Args:
            job_id: The ID of the job to execute
            job_name: The name of the job (for logging)
            due: The fire time of a missed run that is replayed, None for a scheduled run

        Returns:
            False when Chronos is stopping: the job did not run and its fire stays due, so the
            next start replays it
        """
        with track_run(), track_job_run(job_id):
            return self._execute_tracked_job(job_id, job_name, due)

    def _execute_tracked_job(self, job_id: int, job_name: str, due: Optional[datetime]) -> bool:
        # A run reaches Core Hub through the HTTP server of Chronos, which a stop closes first
        if is_stopping():
            logger.info("Chronos is stopping: job %s '%s' did not run, it is left to the next start", job_id, job_name)
            return False
        try:
            cron_log_dir = os.getenv('CRON_LOG_DIR', './logs')
            log_file = os.path.join(cron_log_dir, f"job_{job_id}.log")
            error_file = os.path.join(cron_log_dir, f"job_{job_id}.error.log")
            
            # Log the job execution
            with open(log_file, 'a') as f:
                f.write(f"[{datetime.now(timezone.utc)}] Running job {job_id}: {job_name}\n")
            
            # DIRECTLY execute the job logic instead of making an HTTP request
            # This avoids any potential recursion issues with JSON serialization
            logger.info(f"Executing scheduled job {job_id}: {job_name}")
            
            from gluesync_scheduler.db.database import get_db  # opens the database, see dr_guard
            
            # Get a database connection
            db = next(get_db())
            
            try:
                return self._run_and_record(db, job_id, due, log_file, error_file)
            
            except Exception as e:
                error_message = f"Exception occurred while executing job {job_id}: {str(e)}"
                logger.exception(error_message)
                
                # Log to error file
                with open(error_file, 'a') as f:
                    f.write(f"[{datetime.now(timezone.utc)}] {error_message}\n")
                
                # Re-raise so the scheduler can record the failure
                raise
            finally:
                try:
                    db.close()
                except Exception:
                    pass
            
        except Exception as e:
            logger.exception(f"Error executing job {job_id}: {str(e)}")
            
            # Log the error to the error file
            try:
                with open(error_file, 'a') as f:
                    f.write(f"[{datetime.now(timezone.utc)}] Error executing job {job_id}: {str(e)}\n")
            except Exception:
                pass
            
            # Re-raise so APScheduler marks the job as failed
            raise

    def _run_and_record(self, db: Session, job_id: int, due: Optional[datetime], log_file: str,
                        error_file: str) -> bool:
        """Run the job and write its outcome to its logs; returns what _execute_job does."""
        from gluesync_scheduler.services.job_service import JobService  # job_service imports this module

        try:
            result = JobService(db).run_job(job_id, due=due)
        except RunLeftToNextStart as e:
            logger.info("%s: its run is left to the next start", e)
            with open(log_file, 'a') as f:
                f.write(f"[{datetime.now(timezone.utc)}] Chronos is stopping: run left to the next start\n")
            return False

        # Not after a replay: the job load has just stored next_run, and a stop may have left out
        # that fire since
        if due is None:
            self._store_next_run(db, job_id)

        success = result.get('success', False)
        message = result.get('message', 'Unknown result')
        with open(log_file, 'a') as f:
            f.write(f"[{datetime.now(timezone.utc)}] Job execution {'succeeded' if success else 'failed'}\n")
            f.write(f"Message: {message}\n")
            # Only a limited set of details, to avoid recursion issues
            safe_details = {
                k: v if isinstance(v, (int, float, bool)) else str(v)[:100] for k, v in result.items()
            }
            f.write(f"Details: {safe_details}\n")

        if not success:
            self._record_failure(db, job_id, message, error_file)
            return True
        logger.info("Successfully executed job %s: %s", job_id, message)
        if os.getenv('FIRE_ONCE', 'False').lower() in ('true', '1', 't'):
            self._disable_after_first_run(db, job_id, log_file)
        return True

    def _store_next_run(self, db: Session, job_id: int) -> None:
        """Persist the next scheduled fire time, for the list views and so that the next start does not
        take a fire skipped during this run for a missed one."""
        try:
            with job_changes:  # else a reschedule in between is overwritten with the old fire
                sched_job = self.scheduler.get_job(f"job_{job_id}")
                stopped = not self.scheduler.running  # read after the job: a stop empties the scheduler
                job = db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
                if not job:
                    return
                if sched_job:
                    next_run = sched_job.next_run_time
                elif stopped and job.enabled:
                    next_run = _trigger_for_job(job)[0].get_next_fire_time(None, datetime.now(timezone.utc))
                else:
                    return
                if next_run:
                    job.next_run = next_run
                    db.commit()
        except Exception:
            logger.warning("Failed to refresh next_run for job %s", job_id, exc_info=True)

    def _disable_after_first_run(self, db: Session, job_id: int, log_file: str) -> None:
        """FIRE_ONCE: disable the job after its first successful execution."""
        logger.info("FIRE_ONCE is enabled. Disabling job %s after first execution", job_id)
        with job_changes:
            job = db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
            if not job:
                return
            job.enabled = False
            job.updated_at = datetime.now(timezone.utc)
            db.commit()
            self.remove_job(job_id)
        with open(log_file, 'a') as f:
            f.write(f"[{datetime.now(timezone.utc)}] Job disabled due to FIRE_ONCE setting\n")

    def _record_failure(self, db: Session, job_id: int, message: str, error_file: str) -> None:
        """Log a failed run; raises, so that APScheduler marks it as failed, unless that would only repeat."""
        error_message = f"Error in job {job_id}: {message}"
        with open(error_file, 'a') as f:
            f.write(f"[{datetime.now(timezone.utc)}] {error_message}\n")
        logger.error(error_message)

        if "Failed to connect" in message or "WebSocket" in message or "SDK" in message:
            logger.warning("Job %s failed due to connection issue - continuing scheduler operation", job_id)
            return
        job = db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        last_error_time = _as_utc(job.last_run_error_time) if job and job.last_error_message else None
        if last_error_time and datetime.now(timezone.utc) - last_error_time < timedelta(hours=1):
            logger.warning("Job %s experiencing recurring errors - skipping exception raise to prevent "
                           "scheduler crash", job_id)
            return
        raise RuntimeError(error_message)

# Create a global instance for easy import
scheduler_service = SchedulerService.get_instance()
