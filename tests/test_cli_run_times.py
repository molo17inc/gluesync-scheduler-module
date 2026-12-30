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

The run times the command line stores (cli/job_runner.py, and core/play_pause.py with --job-id).

They are the time the run starts, as JobService.run_job stores it: a fire due while a long run was
going on is later than last_run, so the next start of Chronos sees that it was missed.
"""

import asyncio
import importlib.util
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from gluesync_scheduler.db import database
from gluesync_scheduler.models.models import ScheduledJob, TaskType

SERVICE_FILE = os.path.join(
    os.path.dirname(__file__), "..", "gluesync_scheduler", "services", "scheduler_service.py"
)
IDENTIFIER = "gluesync_job_snapshot"
UTC = timezone.utc
START = datetime(2026, 6, 10, 12, 20, tzinfo=UTC)
FIRE = datetime(2026, 6, 10, 12, 30, tzinfo=UTC)
END = datetime(2026, 6, 10, 12, 40, tzinfo=UTC)


@pytest.fixture
def scheduler_module(tmp_path, monkeypatch):
    """The real scheduler module (conftest stubs it): its import starts a scheduler, which needs a loop."""
    monkeypatch.setenv("CRON_LOG_DIR", str(tmp_path / "cron_logs"))
    loop = asyncio.new_event_loop()
    spec = importlib.util.spec_from_file_location("_real_scheduler_service_cli_run_times", SERVICE_FILE)
    mod = importlib.util.module_from_spec(spec)

    async def _load():
        spec.loader.exec_module(mod)

    loop.run_until_complete(_load())
    yield mod
    mod.SchedulerService.get_instance().scheduler.shutdown(wait=False)
    loop.close()


@pytest.fixture
def session_factory(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}")
    database.Base.metadata.create_all(bind=engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


@pytest.fixture
def runner(monkeypatch, tmp_path, session_factory):
    """The runner on a temporary database, with a clock the test moves."""
    # The runner sets DATA_DIR when it is loaded: the value is put back after the test
    monkeypatch.setenv("DATA_DIR", os.environ.get("DATA_DIR", "./data"))
    from gluesync_scheduler.cli import job_runner

    clock = SimpleNamespace(now=START)

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.now.astimezone(tz) if tz else clock.now.replace(tzinfo=None)

    def _get_db():
        db = session_factory()
        try:
            yield db
        finally:
            db.close()

    monkeypatch.setattr(job_runner, "datetime", _Clock)
    monkeypatch.setattr(job_runner, "get_db", _get_db)
    monkeypatch.setattr(job_runner, "log_dir", str(tmp_path))
    handlers = list(job_runner.logger.handlers)
    yield SimpleNamespace(module=job_runner, clock=clock)
    for handler in [h for h in job_runner.logger.handlers if h not in handlers]:
        job_runner.logger.removeHandler(handler)
        handler.close()


def _add_job(session_factory, **fields):
    with session_factory() as session:
        session.add(ScheduledJob(
            name="snapshot", task_type=TaskType.PIPELINE_SNAPSHOT, cron_expression="30 12 * * *",
            pipeline_id="p1", command="pending", cron_job_identifier=IDENTIFIER, timezone_name="UTC",
            enabled=True, next_run=FIRE, **fields,
        ))
        session.commit()


def _job(session_factory):
    with session_factory() as session:
        return session.query(ScheduledJob).one()


def _utc(value):
    """SQLite returns the stored UTC time without its offset."""
    return value.replace(tzinfo=UTC)


def _status(job):
    return job.last_run, job.last_successful_run, job.last_run_error_time, job.last_error_message


def _run_until_end(monkeypatch, runner, outcome):
    """Run the job from START to END; the outcome is what execute_job returns, or raises."""
    def _execute(_job):
        runner.clock.now = END
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(runner.module, "execute_job", _execute)
    return runner.module.run_job(IDENTIFIER)


@pytest.mark.parametrize("outcome", [True, False, RuntimeError("boom")], ids=["success", "failure", "error"])
def test_fire_missed_during_a_long_run_is_replayed(
    monkeypatch, runner, session_factory, scheduler_module, outcome
):
    _add_job(session_factory)

    _run_until_end(monkeypatch, runner, outcome)

    # Chronos was down at FIRE and starts within the catch-up window
    plan = scheduler_module.plan_missed_runs([_job(session_factory)], END + timedelta(minutes=5))
    assert [run.fire_time for run in plan] == [FIRE]


def test_success_stores_the_start_of_the_run(monkeypatch, runner, session_factory):
    _add_job(session_factory, last_error_message="old", last_run_error_time=START - timedelta(days=1))

    assert _run_until_end(monkeypatch, runner, True) is True

    job = _job(session_factory)
    assert (_utc(job.last_run), _utc(job.last_successful_run)) == (START, START)
    assert (job.last_error_message, job.last_run_error_time) == (None, None)


@pytest.mark.parametrize(
    "outcome, message", [(False, "Job execution failed"), (RuntimeError("boom"), "boom")], ids=["failure", "error"]
)
def test_failure_stores_the_start_of_the_run(monkeypatch, runner, session_factory, outcome, message):
    last_success = START - timedelta(days=1)
    _add_job(session_factory, last_successful_run=last_success)

    assert _run_until_end(monkeypatch, runner, outcome) is False

    job = _job(session_factory)
    assert (_utc(job.last_run), _utc(job.last_run_error_time)) == (START, START)
    assert (job.last_error_message, _utc(job.last_successful_run)) == (message, last_success)


@pytest.mark.parametrize("outcome", [True, False], ids=["success", "failure"])
@pytest.mark.parametrize(
    "later_run",
    [
        {"last_successful_run": FIRE},
        {"last_successful_run": START - timedelta(days=1), "last_run_error_time": FIRE, "last_error_message": "later"},
    ],
    ids=["later_success", "later_failure"],
)
def test_a_fire_that_ran_meanwhile_keeps_its_status(
    monkeypatch, runner, session_factory, scheduler_module, later_run, outcome
):
    """The server ran FIRE while the command line run was going on: its status stays, and it is not replayed."""
    _add_job(session_factory, last_run=FIRE, **later_run)
    before = _status(_job(session_factory))

    assert _run_until_end(monkeypatch, runner, outcome) is outcome

    job = _job(session_factory)
    assert _status(job) == before
    assert scheduler_module.plan_missed_runs([job], END) == []


def test_a_fire_stored_during_the_status_update_keeps_its_status(runner, session_factory):
    """The server stores the run of FIRE after the command read the job and before it writes."""
    _add_job(session_factory)
    stored = []

    def _store_fire_before_the_write(_conn, _cursor, statement, *_args):
        if statement.startswith("UPDATE") and not stored:
            stored.append(True)
            with session_factory() as server:
                server.query(ScheduledJob).update({"last_run": FIRE, "last_successful_run": FIRE})
                server.commit()

    event.listen(session_factory.kw["bind"], "before_cursor_execute", _store_fire_before_the_write)
    runner.module.update_job_status(IDENTIFIER, False, "older", started_at=START)

    assert stored
    job = _job(session_factory)
    assert (_utc(job.last_run), _utc(job.last_successful_run), job.last_error_message) == (FIRE, FIRE, None)


def test_a_run_recorded_at_the_same_time_is_updated(runner, session_factory):
    _add_job(session_factory, last_run=START)

    assert runner.module.update_job_status(IDENTIFIER, False, "boom", started_at=START)

    job = _job(session_factory)
    assert (_utc(job.last_run_error_time), job.last_error_message) == (START, "boom")


def _run_play_pause(monkeypatch, runner, outcome):
    from gluesync_scheduler.core import play_pause

    async def _execute(_self, **_kwargs):
        runner.clock.now = END
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(play_pause, "datetime", runner.module.datetime)
    monkeypatch.setattr(play_pause.PipelineManager, "__init__", lambda self: None)
    monkeypatch.setattr(play_pause.PipelineManager, "execute", _execute)
    monkeypatch.setattr(sys, "argv", ["play_pause.py", "play", "--pipeline", "p1", "--job-id", IDENTIFIER])

    return asyncio.run(play_pause.main_async())


@pytest.mark.parametrize("outcome", [True, False, RuntimeError("boom")], ids=["success", "failure", "error"])
def test_play_pause_script_stores_the_start_of_the_run(monkeypatch, runner, session_factory, outcome):
    """play_pause.py --job-id is the other command that records a run."""
    _add_job(session_factory)

    assert _run_play_pause(monkeypatch, runner, outcome) == (0 if outcome is True else 1)

    job = _job(session_factory)
    assert _utc(job.last_run) == START
    assert _utc(job.last_successful_run if outcome is True else job.last_run_error_time) == START


def test_status_update_without_a_run_stores_the_current_time(runner, session_factory):
    """--update-status and the internal API record a status without the start of a run."""
    _add_job(session_factory)

    assert runner.module.update_job_status(IDENTIFIER, True)

    assert _utc(_job(session_factory).last_run) == START


@pytest.mark.parametrize("outcome", [True, False], ids=["success", "failure"])
def test_play_pause_script_keeps_the_status_of_a_later_fire(monkeypatch, runner, session_factory, outcome):
    _add_job(session_factory, last_run=FIRE, last_successful_run=FIRE)
    before = _status(_job(session_factory))

    _run_play_pause(monkeypatch, runner, outcome)

    assert _status(_job(session_factory)) == before


@pytest.mark.parametrize("module", ["gluesync_scheduler.cli.job_runner", "gluesync_scheduler.core.play_pause"])
def test_the_command_starts_on_its_own(tmp_path, module):
    """In its own process nothing else has loaded the modules the command needs, or made its log directory."""
    # The SDK is not installed where the tests run (see conftest.py)
    names = ("GluesyncSDK", "GluesyncClient", "GluesyncError", "GluesyncConnectionError",
             "GluesyncAuthenticationError", "GluesyncLicenseError")
    (tmp_path / "gluesync_sdk.py").write_text("".join(f"class {name}(Exception): pass\n" for name in names))
    env = {
        **os.environ, "DB_URL": f"sqlite:///{tmp_path / 'scheduler.db'}", "DATA_DIR": str(tmp_path),
        "LOG_DIR": str(tmp_path / "logs"), "PYTHONPATH": str(tmp_path),
    }
    result = subprocess.run(
        [sys.executable, "-m", module, "--help"],
        cwd=os.path.join(os.path.dirname(__file__), ".."), env=env, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
