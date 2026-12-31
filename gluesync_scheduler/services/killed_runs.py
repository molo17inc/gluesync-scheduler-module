# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
The scheduled runs that Chronos did not survive, when their command must not reach Core Hub twice.

The outcome of a run is stored when it ends, so a run killed before that looks like one that never took
place, and the next start replays it. That is right for a command that changes nothing the second time.
Before any other command, a row of begun_runs tells that the run has begun. A start that still finds it
there does not repeat the run: its outcome is unknown.
"""

import logging
from datetime import datetime
from typing import Callable, Optional, Set

from sqlalchemy.orm import Session

from gluesync_scheduler.core import run_context
from gluesync_scheduler.core.job_changes import job_changes
from gluesync_scheduler.core.timezone_utils import as_utc
from gluesync_scheduler.models.models import BegunRun, ScheduledJob, TaskType
from gluesync_scheduler.services import run_events

logger = logging.getLogger(__name__)

# An allow-list: a task type that is not here, a new one too, is never repeated
_REPEATABLE = frozenset({
    TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE,
    TaskType.ENTITY_STOP, TaskType.PIPELINE_STOP, TaskType.GROUP_STOP,
    TaskType.PIPELINE_AUDIT_START, TaskType.PIPELINE_AUDIT_STOP,
    TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP,
})
_REPEATABLE_WITHOUT_SNAPSHOT = frozenset({TaskType.ENTITY_START, TaskType.PIPELINE_START, TaskType.GROUP_START})

OUTCOME_UNKNOWN = ("Chronos ended before it stored the outcome of this run, whose command may have reached "
                   "Core Hub. The outcome is unknown, so the run is not repeated.")

# The ids of the runs that this process has begun: a job can fire before the job load
_begun_here: Set[int] = set()
# Those of them that ended without their outcome being stored: the note stays until a later run of the job stores its own
_ended: Set[int] = set()


def may_repeat(job: ScheduledJob) -> bool:
    """Whether sending the command of the job a second time does no harm."""
    return job.task_type in _REPEATABLE or (
        job.task_type in _REPEATABLE_WITHOUT_SNAPSHOT and not job.with_snapshot)


def note_begun(db: Session, job_id: int, began: datetime, due: Optional[datetime], action: str) -> Optional[int]:
    """Store that a run which must not be repeated is about to send its command; returns the id for forget_begun.

    due is the fire time that it replays, if any, and action the hash of what the job does.
    """
    try:
        with job_changes:  # else the job load finds the row before its id is in _begun_here
            ctx = run_context.current()
            begun = BegunRun(job_id=job_id, began_at=began, due_at=due, action=action, run_id=ctx.run_id if ctx else None)
            db.add(begun)
            db.commit()
            _begun_here.add(begun.id)
            _ended.discard(begun.id)  # SQLite gives the id of a deleted row again
            return begun.id
    except Exception:
        # The run matters more than what happens if it is killed
        db.rollback()
        logger.exception("Could not note that a run of job %s has begun", job_id)
        return None


def note_ended(begun: Optional[int]) -> None:
    """The run has ended, but its outcome could not be stored."""
    if begun is not None:
        _ended.add(begun)


def forget_begun(db: Session, job_id: int, begun: Optional[int]) -> None:
    """Delete the note of a run, and those left by runs of the job that have ended; the caller commits it, with the
    outcome."""
    ids = _ended if begun is None else _ended | {begun}
    if ids:
        db.query(BegunRun).filter(BegunRun.job_id == job_id, BegunRun.id.in_(ids)).delete(synchronize_session=False)


def forget_not_sent(db: Session, job_id: int, begun: Optional[int]) -> None:
    """Delete the note of a run that is left to the next start, which would take it for a killed one. Never raises."""
    for _ in range(2 if begun is not None else 0):
        try:
            forget_begun(db, job_id, begun)
            db.commit()
            return
        except Exception:
            db.rollback()
            logger.exception("Could not delete the note that a run of job %s has begun", job_id)


def settle_killed_runs(db: Session) -> Callable[[ScheduledJob], bool]:
    """Record the runs that an earlier process did not survive, so that the job load does not replay them.

    Of every job, disabled ones too. A fire that came due after a killed run began is still missed.
    Returns what tells whether the missed run of a job may still be a killed one, which could not be recorded.
    """
    with job_changes:
        try:
            killed = [(begun.id, begun.job_id) for begun in db.query(BegunRun).order_by(BegunRun.began_at)
                      if begun.id not in _begun_here]
        except Exception:
            db.rollback()
            logger.exception("Could not look for the runs that were killed")
            return lambda job: not may_repeat(job)
        left = {job_id for begun_id, job_id in killed if not _settle_killed_run(db, begun_id)}
    return lambda job: job.id in left


def _settle_killed_run(db: Session, begun_id: int) -> bool:
    """Whether the killed run is recorded; if not, its note is left to the next start. Never raises."""
    from gluesync_scheduler.services.job_service import JobService  # it imports this module

    try:
        begun = db.get(BegunRun, begun_id)
        job, began, due = db.get(ScheduledJob, begun.job_id), as_utc(begun.began_at), begun.due_at
        due, run_id, action = None if due is None else as_utc(due), begun.run_id, begun.action
        db.delete(begun)
        if job is None:
            db.commit()
            return True
        logger.error("Job %s '%s', run of %s: %s", job.id, job.name, began.isoformat(), OUTCOME_UNKNOWN)
        if job.missed_run_at is not None and as_utc(job.missed_run_at) <= began:
            job.forget_missed_run()
        if job.last_run is None or as_utc(job.last_run) < began:  # else it has run since
            job.last_run = job.last_run_error_time = began
            job.last_error_message = OUTCOME_UNKNOWN
        ctx = run_events.context_for_job(job, run_id=run_id, catch_up_due_at=due)
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("Could not record the killed run %s", begun_id)
        return False
    run_events.report_finished(ctx, False, 0, OUTCOME_UNKNOWN, may_still_apply=True)
    try:  # apart, so that the run is recorded whatever happens to the others
        service = JobService(db)
        if action == service.action_hash(job):  # else an edit has changed what the job covers
            service.drop_stops_before(job, began if due is None else due)
            db.commit()
    except Exception:
        db.rollback()
        logger.exception("Could not drop the stops that wait since before the killed run %s", begun_id)
    return True
