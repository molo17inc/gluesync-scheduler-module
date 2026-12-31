#!/usr/bin/env python3
# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""What a start does with a scheduled run that was killed once its command had gone to Core Hub.

A kill is the database as it was at that moment: nothing the process did later counts.
"""

import shutil
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from test_missed_run_catchup import chronos, minutes_ago, module  # noqa: F401 (fixtures)
from gluesync_scheduler.core.runs_in_progress import job_runs_in_progress
from gluesync_scheduler.core.stop_signal import RunLeftToNextStart
from gluesync_scheduler.db import database
from gluesync_scheduler.models.models import BegunRun, ScheduledJob, TaskType
from gluesync_scheduler.services import job_service, killed_runs, run_events

UTC = timezone.utc
STARTS = (TaskType.ENTITY_START, TaskType.PIPELINE_START, TaskType.GROUP_START)
REPEATED = {
    TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE, *STARTS,
    TaskType.ENTITY_STOP, TaskType.PIPELINE_STOP, TaskType.GROUP_STOP,
    TaskType.PIPELINE_AUDIT_START, TaskType.PIPELINE_AUDIT_STOP,
    TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP,
}


@pytest.fixture(autouse=True)
def reported(monkeypatch):
    """The run events sent to Core Hub."""
    reporter = MagicMock()
    monkeypatch.setattr(run_events, "reporter", reporter)
    monkeypatch.setattr(killed_runs, "_begun_here", set())
    return lambda: [call.args[0] for call in reporter.report.call_args_list]


@pytest.fixture
def killed(chronos, monkeypatch, tmp_path):  # noqa: F811
    """Call run, and leave the database as it was when the command of the first job in it was sent."""
    stored, copy = tmp_path / "scheduler.db", tmp_path / "killed.db"

    def kill(run):
        real_execute = chronos.execute

        def execute(*args, **kwargs):
            if not copy.exists():
                shutil.copy(stored, copy)
            return real_execute(*args, **kwargs)

        monkeypatch.setattr(chronos, "execute", execute)
        run()
        chain_ended()
        monkeypatch.setattr(chronos, "execute", real_execute)
        database.engine.dispose()
        copy.replace(stored)
        killed_runs._begun_here.clear()  # a new process
        chronos.module.scheduler_service._scheduled_since.clear()

    return kill


def chain_ended():
    """The chained events of a run report its end from a thread of their own."""
    deadline = time.monotonic() + 10
    while job_runs_in_progress():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def notes(chronos):  # noqa: F811
    with chronos.session_factory() as db:
        return db.query(BegunRun).count()


def fire(chronos, job_id):  # noqa: F811
    chronos.module.scheduler_service._execute_job(job_id, "job")


@pytest.mark.parametrize("task_type", list(TaskType), ids=lambda task: task.value)
async def test_killed_run_is_repeated_only_when_that_does_no_harm(chronos, killed, reported, task_type):  # noqa: F811
    due = minutes_ago(5)
    job_id = chronos.add_job("job", due, task_type, group_ids='["g1"]')
    killed(lambda: fire(chronos, job_id))
    before = len(reported())

    plan = chronos.start()
    job = chronos.job(job_id)
    if task_type in REPEATED:
        assert [run.fire_time for run in plan] == [due]
        assert job.last_run is None
        return
    assert plan == []
    assert job.last_error_message == killed_runs.OUTCOME_UNKNOWN
    assert job.last_run == job.last_run_error_time
    assert (job.missed_run_at, notes(chronos), job.last_successful_run) == (None, 0, None)
    [event] = reported()[before:]
    assert (event["event"], event["mayStillApply"]) == ("failed", True)
    assert chronos.start() == [], "and it is told once"
    assert len(reported()) == before + 1


@pytest.mark.parametrize("task_type", STARTS, ids=lambda task: task.value)
async def test_killed_start_with_a_snapshot_is_not_repeated(chronos, killed, task_type):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), task_type, with_snapshot=True, group_ids='["g1"]')
    killed(lambda: fire(chronos, job_id))
    assert chronos.start() == []


async def test_killed_replay_is_not_repeated(chronos, killed):  # noqa: F811
    due = minutes_ago(5)
    job_id = chronos.add_job("job", due, TaskType.PIPELINE_SNAPSHOT)
    [run] = chronos.start()
    killed(lambda: chronos.module.scheduler_service._replay(run, [], [], set()))
    assert chronos.job(job_id).missed_run_at is not None, "the replay was still waiting"
    assert chronos.start() == []
    assert chronos.job(job_id).last_error_message == killed_runs.OUTCOME_UNKNOWN


async def test_fire_missed_after_the_kill_is_replayed(chronos):  # noqa: F811
    due = minutes_ago(5)
    job_id = chronos.add_job("job", due, TaskType.PIPELINE_SNAPSHOT)
    note(chronos, job_id, due - timedelta(minutes=15))
    assert [run.fire_time for run in chronos.start()] == [due]


def note(chronos, job_id, began, due=None):  # noqa: F811
    """A run of the job that an earlier process began and did not survive."""
    with chronos.session_factory() as db:
        job = db.get(ScheduledJob, job_id)
        action = job and job_service.JobService(db).action_hash(job)
        db.add(BegunRun(job_id=job_id, began_at=began, due_at=due, action=action))
        db.commit()


async def test_failed_run_before_the_job_load_does_not_bring_the_killed_one_back(chronos, killed):  # noqa: F811
    """A job saved while Core Hub cannot be reached fires before the job load."""
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    killed(lambda: fire(chronos, job_id))
    chronos.failing_job = "job"
    fire(chronos, job_id)
    assert chronos.job(job_id).missed_run_at is not None, "it takes the killed run for a missed one"
    assert chronos.start() == []
    assert notes(chronos) == 0


async def test_replay_killed_after_a_failed_run_beside_it_is_not_repeated(chronos):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    [run] = chronos.start()
    # The replay has sent its command, and the next fire of the job comes and fails before the kill
    note(chronos, job_id, datetime.now(UTC), due=run.fire_time)
    chronos.failing_job = "job"
    fire(chronos, job_id)
    assert chronos.job(job_id).missed_run_at is not None, "the replay was still waiting"
    assert chronos.start() == []


STOP = TaskType.PIPELINE_STOP


@pytest.mark.parametrize("loaded", [True, False], ids=["waiting since an earlier start", "not loaded yet"])
@pytest.mark.parametrize("task_type, columns", [
    (TaskType.PIPELINE_START, {"with_snapshot": True}), (TaskType.PIPELINE_REDO, {}), (TaskType.PIPELINE_SNAPSHOT, {}),
], ids=["start with a snapshot", "redo", "snapshot"])
async def test_older_stop_does_not_undo_the_killed_run(chronos, reported, loaded, task_type, columns):  # noqa: F811
    stop_id = chronos.add_job("stop", minutes_ago(20), STOP)
    if loaded:
        chronos.start()
    job_id = chronos.add_job("job", minutes_ago(10), task_type, **columns)
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    assert chronos.start() == []
    assert chronos.job(stop_id).missed_run_at is None
    assert [event["event"] for event in reported()] == ["failed", "missed"]


def change(chronos, job_id, **columns):  # noqa: F811
    with chronos.session_factory() as db:
        for name, value in columns.items():
            setattr(db.get(ScheduledJob, job_id), name, value)
        db.commit()


@pytest.mark.parametrize("stop, stop_ids, task_type, ids, replayed", [
    (STOP, {}, TaskType.ENTITY_REDO, {"entity_ids": '["e1"]'}, True),
    (TaskType.ENTITY_STOP, {"entity_ids": '["e1", "e2"]'}, TaskType.ENTITY_SNAPSHOT, {"entity_ids": '["e2", "e3"]'}, True),
    (TaskType.GROUP_STOP, {"group_ids": '["g1"]'}, TaskType.ENTITY_REDO, {"entity_ids": '["e9"]'}, True),
    (TaskType.ENTITY_STOP, {"entity_ids": "not json"}, TaskType.ENTITY_REDO, {"entity_ids": '["e1"]'}, True),
    (TaskType.ENTITY_STOP, {"entity_ids": '["e1"]'}, TaskType.ENTITY_REDO, {"entity_ids": '["e1", "e2"]'}, False),
    (TaskType.GROUP_STOP, {"group_ids": '["g1"]'}, TaskType.PIPELINE_REDO, {}, False),
    (TaskType.PIPELINE_SNAPSHOT, {}, TaskType.PIPELINE_REDO, {}, False),
    (TaskType.PIPELINE_SNAPSHOT, {}, TaskType.PIPELINE_START, {"with_snapshot": True}, False),
    (TaskType.PIPELINE_SNAPSHOT, {}, TaskType.ENTITY_REDO, {"entity_ids": '["e1"]'}, True),
    (TaskType.PIPELINE_SNAPSHOT, {}, TaskType.PIPELINE_SNAPSHOT, {}, True),
], ids=["whole pipeline", "some of the entities", "a group", "ids not readable", "fewer entities", "a group of the pipeline",
        "snapshot before a redo", "snapshot before a start", "snapshot of more", "snapshot before a snapshot"])
async def test_only_a_stop_that_the_killed_run_covers_is_dropped(
        chronos, stop, stop_ids, task_type, ids, replayed):  # noqa: F811
    stop_id = chronos.add_job("older", minutes_ago(20), stop)
    job_id = chronos.add_job("job", minutes_ago(10), task_type)
    change(chronos, stop_id, **stop_ids)
    change(chronos, job_id, **ids)
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    assert [run.job_name for run in chronos.start()] == (["older"] if replayed else [])


async def test_older_stop_with_a_chained_change_is_replayed(chronos, monkeypatch):  # noqa: F811
    """Its chained events may end a maintenance."""
    stop_id = chronos.add_job("older", minutes_ago(20), STOP)
    job_id = chronos.add_job("job", minutes_ago(10), TaskType.PIPELINE_REDO)
    monkeypatch.setattr(job_service, "chained_events_change_pipelines", lambda db, job: job == stop_id)
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    assert [run.job_name for run in chronos.start()] == ["older"]


def outcome_not_stored(chronos, job_id, monkeypatch):  # noqa: F811
    with monkeypatch.context() as patch:
        patch.setattr(job_service.JobService, "_settle_missed_run", MagicMock(side_effect=RuntimeError("locked")))
        with pytest.raises(HTTPException):
            fire(chronos, job_id)
    assert notes(chronos) == 1, "it still keeps the run from being repeated"


async def test_note_of_an_outcome_not_stored_goes_with_the_next_outcome(chronos, monkeypatch):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    outcome_not_stored(chronos, job_id, monkeypatch)
    fire(chronos, job_id)
    assert notes(chronos) == 0


async def test_note_of_another_job_stays(chronos, monkeypatch):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    other = chronos.add_job("other", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    outcome_not_stored(chronos, job_id, monkeypatch)
    fire(chronos, other)
    assert notes(chronos) == 1


@pytest.mark.parametrize("failures", [1, 2])
def test_note_that_cannot_be_deleted_does_not_hide_that_the_run_was_left(failures):
    db = MagicMock()
    db.commit.side_effect = [RuntimeError("locked")] * failures + [None]
    killed_runs.forget_not_sent(db, 1, 7)
    assert (db.rollback.call_count, db.commit.call_count) == (failures, 2)


async def test_stop_due_after_the_killed_replay_is_replayed(chronos):  # noqa: F811
    """The replay began after the stop was due, but its own fire time is older."""
    job_id = chronos.add_job("job", minutes_ago(20), TaskType.PIPELINE_REDO)
    chronos.add_job("stop", minutes_ago(10), STOP)
    note(chronos, job_id, minutes_ago(5), due=minutes_ago(20))
    assert [run.job_name for run in chronos.start()] == ["stop"]


@pytest.mark.parametrize("task_type, columns", [
    (TaskType.PIPELINE_REDO, {"pipeline_id": "p2"}), (TaskType.CORE_HUB_BACKUP, {}),
], ids=["another pipeline", "a backup"])
async def test_older_stop_of_something_else_is_replayed(chronos, task_type, columns):  # noqa: F811
    chronos.add_job("stop", minutes_ago(20), STOP)
    job_id = chronos.add_job("job", minutes_ago(10), task_type)
    with chronos.session_factory() as db:
        for name, value in columns.items():
            setattr(db.get(ScheduledJob, job_id), name, value)
        db.commit()
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    assert [run.job_name for run in chronos.start()] == ["stop"]


async def test_older_exit_from_maintenance_is_replayed(chronos):  # noqa: F811
    """Dropping it would leave the pipeline in maintenance."""
    chronos.add_job("exit", minutes_ago(20), TaskType.PIPELINE_EXIT_MAINTENANCE)
    job_id = chronos.add_job("job", minutes_ago(10), TaskType.PIPELINE_REDO)
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    assert [run.job_name for run in chronos.start()] == ["exit"]


async def test_job_disabled_during_the_killed_run_shows_it_too(chronos):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT, enabled=False)
    note(chronos, job_id, minutes_ago(5))
    assert chronos.start() == []
    assert chronos.job(job_id).last_error_message == killed_runs.OUTCOME_UNKNOWN
    assert notes(chronos) == 0


async def test_note_of_a_deleted_job_is_dropped(chronos, reported):  # noqa: F811
    note(chronos, 99, minutes_ago(5))
    assert chronos.start() == []
    assert (notes(chronos), reported()) == (0, [])


async def test_killed_run_that_cannot_be_recorded_is_not_repeated(chronos, monkeypatch, reported):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    chronos.add_job("stop", minutes_ago(5), STOP)
    note(chronos, job_id, minutes_ago(5))
    with monkeypatch.context() as patch:
        patch.setattr(run_events, "context_for_job", MagicMock(side_effect=RuntimeError("locked")))
        assert [run.job_name for run in chronos.start()] == ["stop"], "the others are loaded"
    assert notes(chronos) == 1
    chronos.start()
    assert (notes(chronos), chronos.job(job_id).last_error_message) == (0, killed_runs.OUTCOME_UNKNOWN)


async def test_nothing_that_does_harm_is_repeated_when_the_notes_cannot_be_read(chronos):  # noqa: F811
    chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    chronos.add_job("stop", minutes_ago(5), STOP)
    with chronos.session_factory() as db:
        BegunRun.__table__.drop(db.get_bind())
    assert [run.job_name for run in chronos.start()] == ["stop"]


async def test_killed_run_is_recorded_when_the_stops_cannot_be_dropped(chronos, monkeypatch):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    note(chronos, job_id, minutes_ago(5))
    monkeypatch.setattr(job_service.JobService, "drop_stops_before", MagicMock(side_effect=RuntimeError("locked")))
    assert chronos.start() == []
    assert (notes(chronos), chronos.job(job_id).last_error_message) == (0, killed_runs.OUTCOME_UNKNOWN)


async def test_job_edited_during_the_killed_run_drops_no_stop(chronos):  # noqa: F811
    chronos.add_job("stop", minutes_ago(20), STOP)
    job_id = chronos.add_job("job", minutes_ago(10), TaskType.CORE_HUB_BACKUP)
    note(chronos, job_id, minutes_ago(10) + timedelta(seconds=1))
    change(chronos, job_id, task_type=TaskType.PIPELINE_REDO)
    assert [run.job_name for run in chronos.start()] == ["stop"]


async def test_killed_run_fails_under_the_id_it_started_with(chronos, killed, reported):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    killed(lambda: fire(chronos, job_id))
    [started] = [event for event in reported() if event["event"] == "started"]
    chronos.start()
    assert reported()[-1]["event"] == "failed"
    assert reported()[-1]["run"]["runId"] == started["run"]["runId"]


async def test_run_by_hand_before_the_job_load_keeps_its_outcome(chronos, killed):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    killed(lambda: fire(chronos, job_id))
    with chronos.session_factory() as db:
        job_service.JobService(db).run_job(job_id, manual=True)
    by_hand = chronos.job(job_id).last_run
    assert chronos.start() == []
    job = chronos.job(job_id)
    assert (job.last_run, job.last_error_message, notes(chronos)) == (by_hand, None, 0)


async def test_run_in_progress_at_the_job_load_is_not_taken_for_a_killed_one(chronos, monkeypatch):  # noqa: F811
    """A job enabled before the job load can fire before it."""
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    seen = []

    def load_meanwhile(*_args, **_kwargs):
        chronos.start()
        seen.append(chronos.job(job_id).last_error_message)
        return True, "done", {}

    monkeypatch.setattr(chronos, "execute", load_meanwhile)
    fire(chronos, job_id)
    assert seen == [None]
    job = chronos.job(job_id)
    assert job.last_successful_run
    assert notes(chronos) == 0


@pytest.mark.parametrize("fails", [False, True])
async def test_outcome_clears_the_note(chronos, fails):  # noqa: F811
    job_id = chronos.add_job("job", minutes_ago(5), TaskType.PIPELINE_SNAPSHOT)
    chronos.failing_job = "job" if fails else None
    fire(chronos, job_id)
    assert notes(chronos) == 0


async def test_run_left_to_the_next_start_is_replayed(chronos, monkeypatch):  # noqa: F811
    due = minutes_ago(5)
    job_id = chronos.add_job("job", due, TaskType.PIPELINE_SNAPSHOT)

    def leave(*_args, **_kwargs):
        raise RunLeftToNextStart("stopping")

    monkeypatch.setattr(chronos, "execute", leave)
    fire(chronos, job_id)
    assert notes(chronos) == 0
    assert [run.fire_time for run in chronos.start()] == [due]


def test_note_that_cannot_be_stored_does_not_stop_the_run():
    db = MagicMock()
    db.commit.side_effect = RuntimeError("database is locked")
    assert killed_runs.note_begun(db, 1, datetime.now(UTC), None, "") is None
    db.rollback.assert_called_once()
