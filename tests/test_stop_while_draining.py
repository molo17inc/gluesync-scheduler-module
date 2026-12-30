#!/usr/bin/env python3
"""A fire due between the stop signal and the shutdown event is left to the next start.

On the stop signal uvicorn closes its port, waits for the requests in progress and only then sends the
shutdown event. A job run started in between cannot reach the API of Chronos. These tests stop the real
server, started as the images and a developer start it, while a job run is in progress.
"""

import asyncio
import importlib.util
import os
import runpy
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
import requests
from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

import run_scheduler
from gluesync_scheduler.core import app as app_module
from gluesync_scheduler.core import runs_in_progress, stop_signal
from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.db import database
from gluesync_scheduler.models.models import Base, ScheduledJob, TaskType
from gluesync_scheduler.services import job_service, run_events
from gluesync_scheduler.services.chain_execution_service import chain_execution_service

SERVICE_FILE = os.path.join(ROOT, "gluesync_scheduler", "services", "scheduler_service.py")
UTC = timezone.utc
TIMEOUT = 15
NOT_DURING_THE_TEST = "0 0 29 2 *"

ENTRY_POINTS = {
    "run_scheduler.py": run_scheduler.main,
    "main.py": lambda: runpy.run_path(os.path.join(ROOT, "main.py"), run_name="__main__"),
}


def eventually(condition, what):
    deadline = time.monotonic() + TIMEOUT
    while not condition():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.01)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Chronos:
    """The real server, scheduler and database, with a fake Core Hub."""

    def __init__(self, entry_point, session_factory, port):
        self.entry_point = entry_point
        self.session_factory = session_factory
        self.port = port
        self.scheduler_module = None
        self.loop = None
        self.loaded = threading.Event()
        self.commands = []  # the pipelines whose command reached Core Hub
        self.run_events = MagicMock()  # the reporter
        self.release = threading.Event()  # Core Hub answers the pipeline "slow" once this is set

    # Core Hub

    def command(self, _client, pipeline_id, _group_id=None):
        self.commands.append(pipeline_id)
        if pipeline_id == "slow":
            assert self.release.wait(TIMEOUT)
        return True

    def reported(self, job_id):
        """The run events of the job, oldest first."""
        events = [call.args[0] for call in self.run_events.report.call_args_list]
        return [event for event in events if event["run"]["scheduleId"] == str(job_id)]

    # The database

    def add_job(self, name, cron=NOT_DURING_THE_TEST, task_type=TaskType.PIPELINE_ENTER_MAINTENANCE, **columns):
        with self.session_factory() as db:
            columns = {"pipeline_id": name, **columns}
            job = ScheduledJob(
                name=name, task_type=task_type, cron_expression=cron, timezone_name="UTC",
                command="pending", cron_job_identifier=name, **columns)
            db.add(job)
            db.commit()
            return job.id

    def job(self, job_id):
        with self.session_factory() as db:
            return db.get(ScheduledJob, job_id)

    def missed(self, now):
        """The names of the jobs that a start at this time replays."""
        with self.session_factory() as db:
            return [run.job_name for run in self.scheduler_module.plan_missed_runs(db.query(ScheduledJob).all(), now)]

    # The process

    async def connect(self):
        """In place of the Core Hub connection: a new scheduler, as a new process has (it needs the loop)."""
        while self.port_is_closed():  # connecting takes longer than uvicorn needs to open its port
            await asyncio.sleep(0.01)
        spec = importlib.util.spec_from_file_location("_real_scheduler_service_draining", SERVICE_FILE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.scheduler_module, self.loop = module, asyncio.get_running_loop()
        app_module.scheduler_service = module.scheduler_service
        app_module.plan_missed_runs = module.plan_missed_runs

    def run(self, scenario):
        """Run the server in this (the main) thread until the scenario, in another one, has stopped it."""
        self.loaded.clear()
        stop_signal._stopping = False  # a new process
        errors = []

        def play():
            try:
                if not self.loaded.wait(TIMEOUT):
                    raise TimeoutError("Chronos did not start")
                scenario()
            except Exception as e:
                errors.append(e)
            finally:
                self.release.set()
                signal.raise_signal(signal.SIGTERM)  # a second one changes nothing

        thread = threading.Thread(target=play)
        thread.start()
        self.entry_point()
        thread.join()
        if errors:
            raise errors[0]

    def fire(self, job_id, cron=None):
        """The job comes due now: its stored next_run is the minute that just began."""
        fire_time = datetime.now(UTC).replace(second=0, microsecond=0)
        with self.session_factory() as db:
            job = db.get(ScheduledJob, job_id)
            job.cron_expression = cron or f"{fire_time.minute} {fire_time.hour} * * *"
            job.next_run = fire_time
            db.commit()
        self.set_next_fire(job_id, datetime.now(UTC))

    def set_next_fire(self, job_id, when):
        scheduler = self.scheduler_module.scheduler_service.scheduler
        self.on_loop(lambda: scheduler.modify_job(f"job_{job_id}", next_run_time=when))

    def on_loop(self, function):
        async def call():
            return function()
        return asyncio.run_coroutine_threadsafe(call(), self.loop).result(TIMEOUT)

    def fire_and_wait(self, job_id):
        """Returns once the scheduler is done with the fire, whether the job ran or not."""
        done = threading.Event()
        self.scheduler_module.scheduler_service.scheduler.add_listener(
            lambda event: done.set() if event.job_id == f"job_{job_id}" else None,
            EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)
        self.fire(job_id)
        assert done.wait(TIMEOUT), "the job did not fire"

    def port_is_closed(self):
        with socket.socket() as sock:
            return sock.connect_ex(("127.0.0.1", self.port)) != 0

    def stop_during_slow_run(self, slow_id):
        """Send the stop signal while Core Hub is executing a command; returns once the port is closed."""
        self.fire(slow_id)
        self.stop_once_core_hub_is_busy()

    def stop_once_core_hub_is_busy(self):
        eventually(lambda: "slow" in self.commands, "the slow run reaches Core Hub")
        signal.raise_signal(signal.SIGTERM)
        eventually(self.port_is_closed, "uvicorn closes its port")


@pytest.fixture(params=ENTRY_POINTS)
def chronos(request, tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    port = free_port()
    for name, value in {"HOST": "127.0.0.1", "PORT": str(port), "SSL_ENABLED": "False", "DATA_DIR": str(tmp_path),
                        "CRON_LOG_DIR": str(tmp_path), "CHRONOS_INTERNAL_TOKEN": "test"}.items():
        monkeypatch.setenv(name, value)
    for name in ("SCHEDULER_INTERNAL_HOST", "SCHEDULER_INTERNAL_PORT", "SSL_P12_PATH", "SSL_CERT_FILE",
                 "SSL_KEY_FILE", "GS_DR_CONTROL_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(stop_signal, "_stopping", False)
    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr(database, "SessionLocal", session_factory)

    fake = Chronos(ENTRY_POINTS[request.param], session_factory, port)

    async def loaded():
        fake.loaded.set()

    for name in ("scheduler_service", "plan_missed_runs", "_corehub_link_task", "_catchup_task"):
        monkeypatch.setattr(app_module, name, getattr(app_module, name))  # put back at the end
    for name in ("_ensure_runtime_dirs", "_init_database", "_init_default_settings", "_start_health_check"):
        monkeypatch.setattr(app_module, name, MagicMock())
    monkeypatch.setattr(app_module, "_init_sdk_client", fake.connect)
    monkeypatch.setattr(app_module, "run_event_reporter", fake.run_events)
    monkeypatch.setattr(run_events, "reporter", fake.run_events)
    monkeypatch.setattr(app_module, "_cleanup_stale_webhooks", loaded)
    monkeypatch.setattr(app_module, "_reregister_platform_webhooks", AsyncMock())
    monkeypatch.setattr(app_module, "gluesync_sdk_client", MagicMock(shutdown=AsyncMock()))
    monkeypatch.setattr(chain_execution_service, "execute_chain", AsyncMock())
    for name in ("enter_maintenance_mode", "exit_maintenance_mode", "stop_group"):
        monkeypatch.setattr(CoreHubClient, name, lambda *args: fake.command(*args))
    # Uvicorn raises the signal again once it has stopped, for the handler it found
    previous = signal.signal(signal.SIGTERM, lambda *_: None)
    yield fake
    signal.signal(signal.SIGTERM, previous)
    engine.dispose()


def now_and_in_five_minutes():
    """A cron that fired at the start of this minute and fires again five minutes later, and the first fire."""
    fire_time = datetime.now(UTC).replace(second=0, microsecond=0)
    return f"{fire_time.minute},{(fire_time.minute + 5) % 60} * * * *", fire_time


@pytest.mark.parametrize("job", [
    {},
    # Calls Core Hub itself, so a closed port alone would not hold it back
    {"task_type": TaskType.GROUP_STOP, "group_ids": '["g1"]'},
], ids=["pipeline job", "group job"])
def test_fire_due_while_draining_is_replayed_at_the_next_start(chronos, job):
    slow, due = chronos.add_job("slow"), chronos.add_job("due", **job)

    def stop_then_fire():
        chronos.stop_during_slow_run(slow)
        chronos.fire_and_wait(due)

    chronos.run(stop_then_fire)
    assert chronos.commands == ["slow"]
    assert chronos.job(slow).last_successful_run, "the run in progress at the stop still ends"
    due_job = chronos.job(due)
    assert (due_job.last_run, due_job.last_error_message) == (None, None)
    assert chronos.reported(due) == []

    chronos.run(lambda: eventually(lambda: chronos.job(due).last_successful_run, "the missed run is replayed"))
    assert chronos.commands == ["slow", "due"]


@pytest.mark.parametrize("replay", [False, True], ids=["scheduled run", "replay"])
def test_run_that_finds_the_port_closed_is_left_to_the_next_start(chronos, monkeypatch, tmp_path, replay):
    """The stop signal comes when the run has started and has not called the API of Chronos yet."""
    cron, fire_time = now_and_in_five_minutes()
    slow = chronos.add_job("slow")
    late = chronos.add_job("late", cron, next_run=fire_time) if replay else chronos.add_job("late")
    about_to_call, port_closed = threading.Event(), threading.Event()
    real_payload = job_service.JobService._build_execute_payload

    def payload(service, job, *args, **kwargs):
        if job.name == "late" and not port_closed.is_set():
            about_to_call.set()
            assert port_closed.wait(TIMEOUT)
        return real_payload(service, job, *args, **kwargs)

    monkeypatch.setattr(job_service.JobService, "_build_execute_payload", payload)

    def stop_before_the_call():
        if not replay:
            chronos.fire(late)
        assert about_to_call.wait(TIMEOUT)
        chronos.stop_during_slow_run(slow)
        port_closed.set()
        eventually(lambda: runs_in_progress.runs_in_progress() == 1, "the late run ends")

    chronos.run(stop_before_the_call)
    assert chronos.commands == ["slow"]
    late_job = chronos.job(late)
    assert (late_job.last_run, late_job.last_error_message) == (None, None)
    assert (late_job.missed_run_at is not None) is replay, "the waiting replay keeps its mark"
    assert chronos.missed(datetime.now(UTC)) == ["late"]
    assert (tmp_path / f"job_{late}.log").read_text().endswith("run left to the next start\n")
    reported = chronos.reported(late)
    assert [event["event"] for event in reported] == ["missed"] * replay + ["started", "failed"]
    assert len({event["run"]["runId"] for event in reported}) == 1
    assert "did not run" in reported[-1]["error"]
    assert reported[-1]["mayStillApply"] is False


def test_replay_that_ends_while_draining_does_not_hide_a_fire_left_out(chronos):
    """A replay can run next to a scheduled fire of the same job, which the scheduler then moves past."""
    cron, fire_time = now_and_in_five_minutes()
    slow = chronos.add_job("slow", cron, next_run=fire_time)

    def stop_and_pass_the_next_fire():
        chronos.stop_once_core_hub_is_busy()
        chronos.set_next_fire(slow, datetime.now(UTC) + timedelta(minutes=30))

    chronos.run(stop_and_pass_the_next_fire)
    assert chronos.job(slow).last_successful_run
    assert chronos.missed(fire_time + timedelta(minutes=1)) == [], "it ran"
    assert chronos.missed(fire_time + timedelta(minutes=6)) == ["slow"]


ENTER, EXIT = TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE


@pytest.mark.parametrize("ending, left_out", [(EXIT, ENTER), (ENTER, EXIT)], ids=["exit ends", "enter ends"])
def test_opposite_run_that_ends_while_draining_does_not_drop_a_later_fire(chronos, ending, left_out):
    """The run in progress began before the signal, so the fire left out was due last and still counts."""
    due = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=5)
    running = chronos.add_job("slow", f"{due.minute} {due.hour} * * *", task_type=ending, next_run=due)
    later = chronos.add_job("later", task_type=left_out, pipeline_id="slow")

    def stop_then_fire():
        chronos.stop_once_core_hub_is_busy()
        chronos.fire_and_wait(later)

    chronos.run(stop_then_fire)
    assert chronos.job(running).last_successful_run
    assert chronos.job(later).last_run is None
    assert chronos.missed(datetime.now(UTC)) == ["later"]


@pytest.mark.parametrize("scheduler_stops_first", [False, True])
def test_fire_skipped_as_an_overlap_is_not_replayed(chronos, monkeypatch, scheduler_stops_first):
    """A fire that comes during the previous run of its job is skipped, whether Chronos stops or not.

    The answer to the last request lets the shutdown go on, while the run still has its outcome to store.
    """
    cron, fire_time = now_and_in_five_minutes()
    slow = chronos.add_job("slow")
    real_run_job = job_service.JobService.run_job

    class SixMinutesLater(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(minutes=6)

    def run_job(*args, **kwargs):
        result = real_run_job(*args, **kwargs)
        chronos.scheduler_module.datetime = SixMinutesLater  # the run lasted past the second fire
        if scheduler_stops_first:
            eventually(lambda: not chronos.scheduler_module.scheduler_service.scheduler.running, "the scheduler stops")
        return result

    monkeypatch.setattr(job_service.JobService, "run_job", run_job)

    def overlap_then_stop():
        chronos.fire(slow, cron)
        eventually(lambda: "slow" in chronos.commands, "the slow run reaches Core Hub")
        chronos.set_next_fire(slow, datetime.now(UTC) + timedelta(minutes=30))
        chronos.stop_once_core_hub_is_busy()

    chronos.run(overlap_then_stop)
    assert chronos.job(slow).last_successful_run
    assert chronos.missed(fire_time + timedelta(minutes=6)) == []


@pytest.mark.parametrize("manual, stopping", [(True, True), (False, False)])
def test_other_refused_calls_are_recorded_as_failed(tmp_path, monkeypatch, manual, stopping):
    """The caller of a manual run gets its error; without a stop, a closed port is a failure to show."""
    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}")
    Base.metadata.create_all(engine)
    monkeypatch.setattr(stop_signal, "_stopping", stopping)
    monkeypatch.setattr(job_service, "requests", MagicMock(
        exceptions=requests.exceptions, request=MagicMock(side_effect=requests.exceptions.ConnectionError("refused"))))
    with sessionmaker(bind=engine)() as db:
        job = ScheduledJob(name="job", task_type=TaskType.PIPELINE_ENTER_MAINTENANCE, cron_expression=NOT_DURING_THE_TEST,
                           pipeline_id="p1", command="pending", cron_job_identifier="job")
        db.add(job)
        db.commit()
        result = job_service.JobService(db).run_job(job.id, manual=manual)
        assert not result["success"]
        assert job.last_run
        assert "refused" in job.last_error_message
    engine.dispose()
