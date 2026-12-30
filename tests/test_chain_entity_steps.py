#!/usr/bin/env python3
"""A sync chained event after a pipeline or entity step runs when the last entity of that step is done, whatever events
Core Hub raises: one per entity whose state changes, none when nothing changes."""

import asyncio
import json
import os
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.db.database import Base
from gluesync_scheduler.models.models import ChainedJobEvent, ExecutionMode, ScheduledJob, TaskType
from gluesync_scheduler.services import chain_execution_service
from gluesync_scheduler.services.chain_execution_service import ChainExecutionService

SYNC, ASYNC = ExecutionMode.SYNC, ExecutionMode.ASYNC
CDC_STEPS = [TaskType.PIPELINE_START, TaskType.PIPELINE_REDO, TaskType.ENTITY_START, TaskType.ENTITY_REDO]
SNAPSHOT_STEPS = [TaskType.PIPELINE_SNAPSHOT, TaskType.ENTITY_SNAPSHOT]
STOP_STEPS = [TaskType.PIPELINE_STOP, TaskType.ENTITY_STOP]
yield_to_loop = asyncio.sleep

CDC = {"isSyncActive": True, "isMigrationActive": False}
SNAPSHOT = {"isSyncActive": True, "isMigrationActive": True}
IDLE = {"isSyncActive": False, "isMigrationActive": False}


class Hub:
    """Core Hub on a virtual clock. ``timeline``: (second, {entity: status}, event raised or None), in pipeline p."""

    def __init__(self, *timeline, statuses=None, unfinished=(), snapshot_only=()):
        self.now = 0.0
        self.timeline = list(timeline)
        self.statuses = {"e1": CDC, "e2": CDC, "e3": CDC, **(statuses or {})}
        self.unfinished = unfinished
        self.snapshot_only = snapshot_only  # None: a Core Hub without the entities-list route
        self.webhooks = []
        self.service = ChainExecutionService()

    async def advance(self, seconds):
        self.now += seconds
        while self.timeline and self.timeline[0][0] <= self.now:
            _, statuses, event = self.timeline.pop(0)
            self.statuses.update(statuses)
            if event:
                self._raise_event(event, next(iter(statuses), None))
        await yield_to_loop(0)

    def _raise_event(self, event, entity_id):
        def accepts(webhook, name, value):
            return not webhook[name] or value is None or value in webhook[name]

        for webhook in self.webhooks:
            if (event in webhook["enabledEvents"] and accepts(webhook, "pipelineFilter", "p")
                    and accepts(webhook, "entityFilter", entity_id)):
                self.service.notify_webhook_received(webhook["customHeaders"]["X-Event-ID"])

    def fetch(self, path, *_args, **kwargs):
        if path == "/pipelines/p/snapshot-status":
            if self.unfinished is None:  # cannot be read
                return {"status": "error", "status_code": 500}
            return {e: [{"isCompleted": e not in self.unfinished}] for e in kwargs["params"]["entity"]}
        if path == "/pipelines/p/entities-list":
            if self.snapshot_only is None:
                return {"status": "error", "status_code": 404}
            return {"status": "success", "status_code": 200, "entities": [
                {"entityId": e, "agentEntities": [{"role": "Source", **({"snapshotOnly": True} if e in self.snapshot_only else {})},
                                                  {"role": "Target"}]} for e in self.statuses]}
        assert path == "/pipelines/p/entities-status"
        return {"status": "success", "status_code": 200,
                "entities": [{"entityId": e, "errorState": None, **s} for e, s in self.statuses.items()]}

    async def register(self, stored_webhook, *_args):
        self.webhooks.append(stored_webhook())
        return True

    async def wait_for_webhook(self, key, timeout_seconds):
        deadline = self.now + timeout_seconds
        while not self.service._pre_arrival.pop(key, False):
            if self.now >= deadline:
                return False
            await self.advance(1)
        return True


def _event(pos, task_type, mode=SYNC, pipeline_id="p", entity_ids=None, timeout=3600):
    return SimpleNamespace(id=pos + 1, position=pos, task_type=task_type, execution_mode=mode, pipeline_id=pipeline_id,
                           entity_ids=entity_ids and json.dumps(entity_ids), group_ids=None, webhook_timeout_seconds=timeout)


def _job(task_type, entity_ids=None):
    if task_type.name.startswith("ENTITY_") and entity_ids is None:
        entity_ids = ["e1", "e2"]
    return SimpleNamespace(id=7, name="job", task_type=task_type, pipeline_id="p", group_ids=None,
                           entity_ids=entity_ids and json.dumps(entity_ids))


def _in_the_database(service, job, *events):
    """The database of Chronos holds this job and its chain, for the webhooks that are built from it."""
    webhooks = [chain_execution_service._completion_webhook(*pair)
                for pair in chain_execution_service._sync_events_with_preceding(events, job)]
    return patch.object(service, "_stored_webhooks", return_value=({w["id"]: w for w in webhooks if w}, set()))


def _run(hub, job, *events, execute=None):
    """Registers the webhooks of the job, then runs its chain: its errors, and (position, second) of each event sent."""
    sent = []

    async def record(event, _db=None):
        ok = True if execute is None else await execute(event)
        sent.append((event.position, hub.now))
        return ok

    db = MagicMock()
    db.query.return_value.filter.return_value.order_by.return_value.all.return_value = list(events)
    service = hub.service
    with patch.object(CoreHubClient, "_instance", None), \
            patch.object(CoreHubClient, "__init__", return_value=None), \
            patch.object(CoreHubClient, "fetch_core_hub", side_effect=hub.fetch), \
            patch.object(chain_execution_service, "time", SimpleNamespace(monotonic=lambda: hub.now)), \
            patch.object(chain_execution_service, "_get_corehub_base", return_value="http://hub"), \
            patch.object(asyncio, "sleep", hub.advance), \
            _in_the_database(service, job, *events), \
            patch.object(service, "_upsert_webhook_with_retry", hub.register), \
            patch.object(service, "_wait_for_webhook", hub.wait_for_webhook), \
            patch.object(service, "_execute_chained_event", side_effect=record):
        asyncio.run(service._register_webhooks_batch(events, job))
        result = asyncio.run(service.execute_chain(job, db))
    return result["errors"], sent


def _after(**kwargs):
    return _event(0, TaskType.PIPELINE_STOP, **kwargs)


@pytest.mark.parametrize("task_type", [*CDC_STEPS, *SNAPSHOT_STEPS])
def test_a_sync_event_waits_for_the_last_entity_of_the_step(task_type):
    done = IDLE if task_type in SNAPSHOT_STEPS else CDC
    hub = Hub((4, {"e1": done}, "ENTITY_SNAPSHOT_COMPLETED"), (4, {"e1": done}, "ENTITY_CDC_STARTED"),
              (42, {"e2": done}, "ENTITY_SNAPSHOT_COMPLETED"), (42, {"e2": done}, "ENTITY_CDC_STARTED"),
              statuses={"e1": SNAPSHOT, "e2": SNAPSHOT})
    errors, sent = _run(hub, _job(task_type), _after())
    assert (errors, sent) == ([], [(0, 45)])


@pytest.mark.parametrize("task_type", [*CDC_STEPS, *STOP_STEPS])
def test_a_step_that_changes_nothing_does_not_hold_the_chain(task_type):
    statuses = dict.fromkeys(("e1", "e2", "e3"), IDLE) if task_type in STOP_STEPS else None
    errors, sent = _run(Hub(statuses=statuses), _job(task_type), _after())
    assert (errors, sent) == ([], [(0, 0)])


@pytest.mark.parametrize("task_type", [*CDC_STEPS, *SNAPSHOT_STEPS, *STOP_STEPS, TaskType.PIPELINE_ENTER_MAINTENANCE])
def test_an_event_on_another_pipeline_runs(task_type):
    done = CDC if task_type in CDC_STEPS else IDLE
    raised = {"STOP": "ENTITY_CDC_STOPPED", "MAINTENANCE": "PIPELINE_ENTER_MAINTENANCE", "SNAPSHOT": "ENTITY_SNAPSHOT_COMPLETED"}
    hub = Hub((4, {"e1": done, "e2": done}, raised.get(task_type.name.rsplit("_", 1)[1], "ENTITY_CDC_STARTED")),
              statuses={"e1": SNAPSHOT, "e2": SNAPSHOT} if done == CDC or task_type in SNAPSHOT_STEPS else {})
    errors, sent = _run(hub, _job(task_type), _after(pipeline_id="q", entity_ids=["x"]))
    assert errors == []
    assert [position for position, _ in sent] == [0]
    assert sent[0][1] <= 5


def test_an_event_on_other_entities_runs_after_the_end_of_an_exit_from_maintenance():
    hub = Hub((30, {}, "PIPELINE_EXIT_MAINTENANCE"))
    errors, sent = _run(hub, _job(TaskType.PIPELINE_EXIT_MAINTENANCE), _after(pipeline_id="q", entity_ids=["x"]))
    assert (errors, sent) == ([], [(0, 30)])


@pytest.mark.parametrize("task_type", CDC_STEPS)
def test_the_gap_between_the_snapshot_and_cdc_is_not_the_end(task_type):
    """A stop sent in that gap stops nothing, and CDC then starts."""
    hub = Hub((10, {"e1": IDLE}, "ENTITY_SNAPSHOT_COMPLETED"), (28, {"e1": CDC}, "ENTITY_CDC_STARTED"),
              statuses={"e1": SNAPSHOT})
    errors, sent = _run(hub, _job(task_type), _after())
    assert (errors, sent) == ([], [(0, 30)])


@pytest.mark.parametrize("task_type", CDC_STEPS)
def test_an_entity_registered_for_snapshot_only_is_not_waited_for_to_run_cdc(task_type):
    hub = Hub((10, {"e2": IDLE}, "ENTITY_SNAPSHOT_COMPLETED"), statuses={"e2": SNAPSHOT}, snapshot_only=["e2"])
    errors, sent = _run(hub, _job(task_type), _after(timeout=30))
    assert (errors, sent) == ([], [(0, 10)])


def test_a_core_hub_that_does_not_list_the_snapshot_only_entities_costs_the_idle_wait():
    errors, sent = _run(Hub(statuses={"e2": IDLE}, snapshot_only=None), _job(TaskType.PIPELINE_START), _after())
    assert (errors, sent) == ([], [(0, 60)])


def test_the_other_entities_of_the_pipeline_do_not_hold_an_entity_step():
    errors, sent = _run(Hub(statuses={"e3": SNAPSHOT}), _job(TaskType.ENTITY_START), _after())
    assert (errors, sent) == ([], [(0, 0)])


def test_a_pipeline_step_limited_to_some_entities_waits_for_those():
    """Chronos sends entity_ids with every pipeline step that has them, and Core Hub acts on them only."""
    errors, sent = _run(Hub(statuses={"e3": SNAPSHOT}), _job(TaskType.PIPELINE_START, ["e1"]), _after())
    assert (errors, sent) == ([], [(0, 0)])


@pytest.mark.parametrize("task_type", [*CDC_STEPS, *SNAPSHOT_STEPS])
def test_a_snapshot_stopped_before_its_end_fails_the_event(task_type):
    hub = Hub((12, {"e2": IDLE}, "ENTITY_CDC_STOPPED"), statuses={"e2": SNAPSHOT}, unfinished=["e2"])
    errors, sent = _run(hub, _job(task_type), _after())
    assert errors[0].endswith("did not run: the snapshot of e2 stopped before its end")
    assert sent == []


@pytest.mark.parametrize("task_type", [TaskType.PIPELINE_START, TaskType.PIPELINE_SNAPSHOT])
def test_the_timeout_says_that_the_progress_of_the_snapshots_cannot_be_read(task_type):
    hub = Hub((10, {"e2": IDLE}, None), statuses={"e2": SNAPSHOT}, unfinished=None)
    errors, sent = _run(hub, _job(task_type), _after(timeout=60))
    assert errors[0].endswith("within 60 s: the progress of its snapshots could not be read")
    assert sent == []


def test_an_answer_of_core_hub_in_another_shape_fails_the_event():
    hub = Hub()
    fetch = hub.fetch

    def without_ids(path, *args, **kwargs):
        answer = fetch(path, *args, **kwargs)
        for status in answer["entities"]:
            del status["entityId"]
        return answer

    hub.fetch = without_ids
    errors, sent = _run(hub, _job(TaskType.PIPELINE_START), _after())
    assert errors == ["Chained event pos=0 (TaskType.PIPELINE_STOP) did not run: Core Hub's answer about the step before "
                      "it was not understood (KeyError('entityId'))"]
    assert sent == []


def _wait_until(deadline, is_over):
    async def wait():
        try:
            await ChainExecutionService._wait_for_entities(_job(TaskType.PIPELINE_START), deadline)
        finally:
            released.set()  # asyncio.run waits for the thread of the read

    released = threading.Event()
    watch = SimpleNamespace(is_over=lambda: is_over(released), describe=lambda: "seen before")
    with patch.object(chain_execution_service, "_StepWatch", return_value=watch), \
            patch.object(chain_execution_service, "_STATUS_POLL_SECONDS", 0.05):
        asyncio.run(wait())


def test_a_read_of_core_hub_that_hangs_does_not_outlast_the_timeout():
    deadline = time.monotonic() + 0.1
    with pytest.raises(TimeoutError, match="Core Hub did not answer in time"):
        _wait_until(deadline, lambda released: released.wait(3))
    assert time.monotonic() - deadline < 2


def test_a_step_that_ends_right_before_the_timeout_is_still_seen():
    _wait_until(time.monotonic() - 1, lambda _: True)


def test_the_registration_error_of_a_deleted_event_is_forgotten():
    """SQLite gives its ID to another event."""
    errors = {4: "HTTP 500", 5: "HTTP 500"}
    service = ChainExecutionService()
    with patch.object(ChainExecutionService, "_webhook_errors", errors), \
            patch.object(service, "_delete_webhooks_batch", AsyncMock()):
        service.sync_delete_webhooks_for_events([4])
    assert errors == {5: "HTTP 500"}


def test_the_step_waited_for_is_the_preceding_chained_event():
    hub = Hub((17, {"e2": IDLE}, "ENTITY_SNAPSHOT_COMPLETED"), statuses={"e1": SNAPSHOT, "e2": SNAPSHOT})
    events = _event(0, TaskType.ENTITY_SNAPSHOT, entity_ids=["e2"]), _event(1, TaskType.PIPELINE_START, pipeline_id="q")
    errors, sent = _run(hub, _job(TaskType.QUERY_STUDIO), *events)
    assert (errors, sent) == ([], [(0, 0), (1, 20)])


@pytest.mark.parametrize("task_type", [TaskType.PIPELINE_START, TaskType.ENTITY_STOP, TaskType.PIPELINE_ENTER_MAINTENANCE,
                                       TaskType.PIPELINE_EXIT_MAINTENANCE])
def test_a_failed_async_step_stops_the_chain_at_once(task_type):
    async def fail(event):
        return event.position != 0

    hub = Hub()
    events = _event(0, task_type, ASYNC, entity_ids=["e1"]), _event(1, TaskType.PIPELINE_STOP)
    errors, sent = _run(hub, _job(TaskType.QUERY_STUDIO), *events, execute=fail)
    assert errors == ["Chained event pos=1 (TaskType.PIPELINE_STOP) did not run: the step before it failed",
                      "An async event failed or timed out"]
    assert sent == [(0, 0)]


def test_an_exit_from_maintenance_that_is_not_reported_fails_the_event_at_the_timeout():
    errors, sent = _run(Hub(), _job(TaskType.PIPELINE_EXIT_MAINTENANCE), _after(timeout=20))
    assert errors == ["Chained event pos=0 (TaskType.PIPELINE_STOP) did not run: the step before it did not end within "
                      "20 s: Core Hub did not report the end of the maintenance"]
    assert sent == []


@pytest.mark.parametrize("task_type", list(TaskType))
def test_only_an_exit_from_maintenance_needs_a_webhook(task_type):
    hub = Hub()
    job, event = _job(task_type), _after(pipeline_id="q", entity_ids=["x"])
    with patch.object(chain_execution_service, "_get_corehub_base", return_value="http://hub"), \
            _in_the_database(hub.service, job, event), \
            patch.object(hub.service, "_upsert_webhook_with_retry", hub.register):
        asyncio.run(hub.service._register_webhooks_batch([event], job))
    filters = [(w["pipelineFilter"], w["entityFilter"], w["groupFilter"]) for w in hub.webhooks]
    assert filters == ([(["p"], [], [])] if task_type == TaskType.PIPELINE_EXIT_MAINTENANCE else [])


@pytest.fixture
def session_factory():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


def _store(db, job_id, task_type, *chain):
    """A job with id ``job_id`` on pipeline p, then its chain on pipeline q: (event id, task type, mode)."""
    db.add(ScheduledJob(id=job_id, name=f"job {job_id}", task_type=task_type, pipeline_id="p", cron_expression="0 0 * * *",
                        enabled=False, cron_job_identifier=f"job-{job_id}", command=""))
    for position, (event_id, event_type, mode) in enumerate(chain):
        db.add(ChainedJobEvent(id=event_id, parent_job_id=job_id, position=position, task_type=event_type, pipeline_id="q",
                               execution_mode=mode))
    db.commit()


def _hook(webhook_id, events, pipeline_id="q"):
    return {"id": webhook_id, "enabledEvents": events, "pipelineFilter": [pipeline_id], "entityFilter": [], "groupFilter": []}


def _cleanup(session_factory, webhooks):
    """Runs the startup cleanup; what it returns, and the list it writes to Core Hub (None when it writes none)."""
    put = MagicMock(return_value=SimpleNamespace(status_code=200))
    answer = SimpleNamespace(status_code=200, json=webhooks if callable(webhooks) else lambda: webhooks)
    with patch("gluesync_scheduler.db.database.SessionLocal", session_factory), \
            patch.object(chain_execution_service, "_get_corehub_base", return_value="http://hub"), \
            patch.object(chain_execution_service, "_get_corehub_auth_headers", return_value={}), \
            patch.object(chain_execution_service.requests, "get", return_value=answer), \
            patch.object(chain_execution_service.requests, "put", put):
        changed = asyncio.run(ChainExecutionService.cleanup_stale_webhooks())
    return changed, put.call_args and put.call_args.kwargs["json"]


def test_the_startup_cleanup_corrects_the_webhooks_of_older_releases(session_factory):
    with session_factory() as db:
        _store(db, 1, TaskType.PIPELINE_STOP, (1, TaskType.PIPELINE_START, SYNC), (2, TaskType.GROUP_SNAPSHOT, SYNC),
               (3, TaskType.PIPELINE_STOP, SYNC))
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
    customer = _hook("customer", ["GROUP_CDC_STARTED"])
    changed, written = _cleanup(session_factory, [
        _hook("chronos-sync-1", ["ENTITY_CDC_STOPPED"]), _hook("chronos-sync-3", ["GROUP_SNAPSHOT_COMPLETED"]),
        _hook("chronos-sync-4", ["PIPELINE_EXIT_MAINTENANCE"]), _hook("chronos-sync-99", ["PIPELINE_EXIT_MAINTENANCE"]), customer,
    ])
    assert changed == 4
    assert [(w["id"], w["pipelineFilter"]) for w in written] == [("customer", ["q"]), ("chronos-sync-4", ["p"])]
    assert written[0] is customer


def test_the_startup_cleanup_keeps_a_webhook_that_is_right(session_factory):
    with session_factory() as db:
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
    assert _cleanup(session_factory, [_hook("chronos-sync-4", ["PIPELINE_EXIT_MAINTENANCE"], "p")]) == (0, None)


def test_the_startup_cleanup_adds_a_webhook_that_is_missing(session_factory):
    with session_factory() as db:
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
    errors = {4: "CoreHub URL unknown"}
    with patch.object(ChainExecutionService, "_webhook_errors", errors):
        changed, written = _cleanup(session_factory, [])
    assert (changed, [(w["id"], w["pipelineFilter"]) for w in written]) == (1, [("chronos-sync-4", ["p"])])
    assert errors == {}


def test_the_startup_cleanup_keeps_an_edit_made_while_core_hub_answers(session_factory):
    with session_factory() as db:
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))

    def move_the_job():
        with session_factory() as db:
            db.query(ScheduledJob).update({"pipeline_id": "r"})
            db.commit()
        return [_hook("chronos-sync-4", ["PIPELINE_EXIT_MAINTENANCE"], "r")]

    assert _cleanup(session_factory, move_the_job) == (0, None)


@pytest.fixture
def core_hub_webhooks():
    """The webhooks Core Hub holds, by id, as the chain service writes them."""
    stored = {}
    service = chain_execution_service.chain_execution_service

    async def upsert(stored_webhook, *_args):
        webhook = stored_webhook()
        stored[webhook["id"]] = webhook
        return True

    async def delete(webhook_ids):
        for webhook_id in webhook_ids:
            stored.pop(webhook_id, None)

    with patch.object(chain_execution_service, "_get_corehub_base", return_value="http://hub"), \
            patch.object(service, "_upsert_webhook_with_retry", upsert), \
            patch.object(service, "_delete_webhooks_batch", delete):
        yield stored


def _edit(db, **change):
    from gluesync_scheduler.models.schemas import JobUpdate
    from gluesync_scheduler.services.job_service import JobService

    job_service = JobService(db)
    job_service.scheduler_service = MagicMock()
    job_service.update_job(2, JobUpdate(**change))


@pytest.mark.parametrize("change, pipelines", [
    ({"pipeline_id": "r"}, [["r"]]), ({"task_type": TaskType.PIPELINE_START}, []), ({"name": "same step"}, [["old"]]),
], ids=["pipeline", "task type", "neither"])
def test_an_edit_of_the_job_that_keeps_its_chain_refreshes_the_webhooks(session_factory, core_hub_webhooks, change, pipelines):
    core_hub_webhooks["chronos-sync-4"] = _hook("chronos-sync-4", ["PIPELINE_EXIT_MAINTENANCE"], "old")
    with session_factory() as db, patch("gluesync_scheduler.db.database.SessionLocal", session_factory):
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
        _edit(db, **change)
    assert [w["pipelineFilter"] for w in core_hub_webhooks.values()] == pipelines


def _run_with_edit(session_factory, core_hub_webhooks, edit):
    """Runs the chain of job 2 (event 4, after an exit from maintenance on p), calling ``edit`` with a session of its own
    while the chain waits; the pipelines of the webhooks Core Hub holds then, by webhook ID."""
    service = chain_execution_service.chain_execution_service
    during = {}

    async def edit_while_waiting(_key, timeout_seconds):
        def in_a_thread():
            with session_factory() as other:
                edit(other)
        await asyncio.to_thread(in_a_thread)
        during.update(_pipelines(core_hub_webhooks))
        return True

    with session_factory() as db, \
            patch("gluesync_scheduler.db.database.SessionLocal", session_factory), \
            patch.object(service, "_wait_for_webhook", edit_while_waiting), \
            patch.object(service, "_execute_chained_event", AsyncMock(return_value=True)):
        _store(db, 2, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
        job = db.get(ScheduledJob, 2)
        service.sync_register_webhooks_for_events([db.get(ChainedJobEvent, 4)], job)
        assert asyncio.run(service.execute_chain(job, db))["errors"] == []
    return during


def _pipelines(webhooks):
    return {webhook_id: webhook["pipelineFilter"] for webhook_id, webhook in webhooks.items()}


SENT_AGAIN = [{"task_type": TaskType.PIPELINE_STOP, "pipeline_id": "q", "execution_mode": SYNC}]


@pytest.mark.parametrize("change, during, after", [
    ({}, {"chronos-sync-4": ["p"]}, {"chronos-sync-4": ["r"]}),
    ({"chained_events": SENT_AGAIN}, {"chronos-sync-4": ["p"], "chronos-sync-10": ["r"]}, {"chronos-sync-10": ["r"]}),
    ({"chained_events": []}, {"chronos-sync-4": ["p"]}, {}),
], ids=["chain kept", "chain sent again", "chain cleared"])
def test_an_edit_during_the_chain_leaves_the_webhook_it_waits_for(session_factory, core_hub_webhooks, change, during, after):
    """The UI sends the chain with every edit, and its events are stored again with other IDs."""
    with session_factory() as db:
        _store(db, 3, TaskType.PIPELINE_STOP, (9, TaskType.PIPELINE_START, SYNC))  # SQLite gives the highest ID again
    assert _run_with_edit(session_factory, core_hub_webhooks, lambda db: _edit(db, pipeline_id="r", **change)) == during
    assert _pipelines(core_hub_webhooks) == after


def test_the_end_of_an_edited_chain_leaves_the_webhook_of_a_job_that_got_its_event_id(session_factory, core_hub_webhooks):
    def clear_the_chain_and_create_a_job(db):
        _edit(db, chained_events=[])
        _store(db, 3, TaskType.PIPELINE_EXIT_MAINTENANCE, (4, TaskType.PIPELINE_START, SYNC))
        db.query(ScheduledJob).filter(ScheduledJob.id == 3).update({"pipeline_id": "z"})
        db.commit()
        chain_execution_service.chain_execution_service.sync_register_webhooks_for_events(
            [db.get(ChainedJobEvent, 4)], db.get(ScheduledJob, 3))

    _run_with_edit(session_factory, core_hub_webhooks, clear_the_chain_and_create_a_job)
    assert _pipelines(core_hub_webhooks) == {"chronos-sync-4": ["z"]}


def test_the_timeout_says_that_the_webhook_could_not_be_registered():
    hub = Hub()

    async def refused(_webhook, _url, on_failure):
        on_failure(1, 1, "HTTP 500: disk full")
        return False

    hub.register = refused
    errors, sent = _run(hub, _job(TaskType.PIPELINE_EXIT_MAINTENANCE), _after(timeout=20))
    assert errors[0].endswith("Core Hub did not report the end of the maintenance; its webhook was not registered: HTTP 500: disk full")
    assert sent == []


def test_a_registration_error_is_not_the_reason_when_the_event_itself_fails():
    async def refuse(_event):
        return False

    hub = Hub()
    hub.service._webhook_errors = {1: "HTTP 500: disk full"}
    errors, _ = _run(hub, _job(TaskType.PIPELINE_STOP), _after(), execute=refuse)
    assert errors == ["Chained event pos=0 (TaskType.PIPELINE_STOP) failed"]
