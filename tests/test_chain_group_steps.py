#!/usr/bin/env python3
"""A sync chained event after a group step: Core Hub raises no GROUP_* event, so the chain reads when the
group's snapshot is over from the entity status."""

import asyncio
import json
import os
import sys
from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.models.models import ExecutionMode, TaskType
from gluesync_scheduler.services import chain_execution_service
from gluesync_scheduler.services.chain_execution_service import ChainExecutionService

SNAPSHOT_STEPS = [TaskType.GROUP_START, TaskType.GROUP_SNAPSHOT, TaskType.GROUP_REDO]
GROUP_STEPS = [*SNAPSHOT_STEPS, TaskType.GROUP_STOP]
yield_to_loop = asyncio.sleep


def _error(code, message="down"):
    """What fetch_core_hub returns for an error: ``message`` is Core Hub's whole answer."""
    body = json.dumps({"notificationId": "5b0c", "exceptionMessage": f"{message}{'.' * 200}", "message": message})
    return {"status": "error", "status_code": code, "error": "request_failed", "message": body}


def _answer(entries):
    """What fetch_core_hub returns for a JSON array."""
    return {"status": "success", "status_code": 200, "entities": entries}


SUMMARY = _answer([
    {"entityId": "a1", "entityName": "small", "groupId": "g1"},
    {"entityId": "a2", "entityName": "large", "groupId": "g1"},
    {"entityId": "b1", "entityName": "other", "groupId": "g2"},
    {"entityId": "n1", "entityName": "never started", "groupId": "g1"},
])


def _status(*migrating, idle=(), error=None):
    """entities-status: n1 was never started, so Core Hub does not list it."""
    return _answer([
        {"entityId": e, "isSyncActive": e not in idle, "isMigrationActive": e in migrating,
         "errorState": {"message": error} if error and e in migrating else None}
        for e in ("a1", "a2", "b1")
    ])


class Hub:
    """Answers the entity list, then the given status answers in order (the last one repeats)."""

    def __init__(self, *statuses, summary=(SUMMARY,), entities=(), snapshot_status=MappingProxyType({})):
        self.answers = {"entities-summary": list(summary), "entities": list(entities), "entities-status": list(statuses)}
        self.snapshot_status = snapshot_status
        self.calls = []

    def fetch(self, path, *_args, **kwargs):
        if path == "/pipelines/p/snapshot-status":
            assert kwargs["raw"] is True
            if callable(self.snapshot_status):
                return self.snapshot_status()
            return {e: self.snapshot_status.get(e, [{"isCompleted": True}]) for e in kwargs["params"]["entity"]}
        kind = path.rsplit("/", 1)[1]
        assert path == f"/pipelines/p/{kind}"
        self.calls.append(kind)
        answers = self.answers[kind]
        return answers.pop(0) if len(answers) > 1 else answers[0]


def _step(pos, mode, task_type, group_ids='["g1"]', timeout=60):
    return SimpleNamespace(id=pos + 1, position=pos, task_type=task_type, execution_mode=mode, pipeline_id="p",
                           group_ids=group_ids, webhook_timeout_seconds=timeout)


def _run(hub, job, events, execute=None):
    """Runs the chain; returns its errors, the positions of the events sent, and when each was sent (hub calls so far)."""
    svc = ChainExecutionService()
    sent, errors, clock = [], [], [0.0]

    async def advance(seconds):
        clock[0] += seconds
        await yield_to_loop(0)

    async def record(event, _db=None):
        ok = True if execute is None else await execute(event)
        sent.append((event.position, len(hub.calls)))
        return ok

    with patch.object(CoreHubClient, "_instance", None), \
            patch.object(CoreHubClient, "__init__", return_value=None), \
            patch.object(CoreHubClient, "fetch_core_hub", side_effect=hub.fetch), \
            patch.object(chain_execution_service, "time", SimpleNamespace(monotonic=lambda: clock[0]), create=True), \
            patch.object(asyncio, "sleep", advance), \
            patch.object(svc, "_wait_for_webhook", AsyncMock(return_value=False)), \
            patch.object(svc, "_execute_chained_event", side_effect=record):
        asyncio.run(svc._run_chained_events(job, events, None, errors))
    return errors, sent


def _job(task_type, group_ids='["g1"]'):
    return SimpleNamespace(id=1, task_type=task_type, pipeline_id="p", group_ids=group_ids)


def _after(task_type=TaskType.PIPELINE_STOP, **kwargs):
    return _step(0, ExecutionMode.SYNC, task_type, group_ids=None, **kwargs)


@pytest.mark.parametrize("task_type", GROUP_STEPS)
def test_a_sync_event_runs_after_a_group_step_that_snapshots_nothing(task_type):
    errors, sent = _run(Hub(_status()), _job(task_type), [_after()])
    assert errors == []
    assert [pos for pos, _ in sent] == [0]


@pytest.mark.parametrize("task_type", SNAPSHOT_STEPS)
def test_a_sync_event_waits_for_the_last_entity_of_the_group(task_type):
    hub = Hub(_status("a1", "a2"), _status("a2"), _status())
    errors, sent = _run(hub, _job(task_type), [_after()])
    assert errors == []
    assert sent == [(0, 4)]
    assert hub.calls == ["entities-summary"] + ["entities-status"] * 3


def test_every_group_of_the_step_is_waited_for():
    errors, sent = _run(Hub(_status("b1"), _status()), _job(TaskType.GROUP_SNAPSHOT, '["g1", "g2"]'), [_after()])
    assert (errors, sent) == ([], [(0, 3)])


def test_the_snapshot_of_another_group_does_not_hold_the_chain():
    errors, sent = _run(Hub(_status("b1")), _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, sent) == ([], [(0, 2)])


def test_an_unreadable_status_is_not_taken_for_the_end_of_the_snapshot():
    unreadable = [_error(code) for code in (401, 408, 425, 429, 500, 504)]
    hub = Hub(_status("a1"), None, *unreadable, _status(), summary=(_error(500), SUMMARY))
    errors, sent = _run(hub, _job(TaskType.GROUP_SNAPSHOT), [_after(timeout=60)])
    assert (errors, sent) == ([], [(0, 11)])


def test_a_core_hub_without_the_entity_summary_is_asked_for_the_full_list():
    full = _answer([{"entity": entity} for entity in SUMMARY["entities"]])
    hub = Hub(_status("a2"), _status(), summary=(_error(404),), entities=(full,))
    errors, sent = _run(hub, _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, sent) == ([], [(0, 4)])


@pytest.mark.parametrize("task_type", [TaskType.GROUP_START, TaskType.GROUP_REDO])
def test_the_gap_between_the_snapshot_and_cdc_is_not_the_end(task_type):
    """A stop sent in that gap stops nothing, and CDC then starts."""
    gap = [_status(idle=["a2"])] * 11  # 5 s apart
    errors, sent = _run(Hub(_status("a2"), *gap, _status()), _job(task_type), [_after(timeout=600)])
    assert (errors, sent) == ([], [(0, 14)])


def test_an_entity_that_stays_idle_after_its_snapshot_does_not_hold_the_chain():
    errors, sent = _run(Hub(_status("a2"), _status(idle=["a2"])), _job(TaskType.GROUP_REDO), [_after(timeout=600)])
    assert (errors, sent) == ([], [(0, 15)])


@pytest.mark.parametrize("progress", [[{"isCompleted": False}], []], ids=["half-way", "before its first page"])
@pytest.mark.parametrize("task_type", SNAPSHOT_STEPS)
def test_a_snapshot_stopped_before_its_end_fails_the_event(task_type, progress):
    hub = Hub(_status("a1", "a2"), _status(idle=["a1", "a2"]), snapshot_status={"a2": progress})
    errors, sent = _run(hub, _job(task_type), [_after()])
    assert errors[0].endswith("did not run: the snapshot of a2 stopped before its end")
    assert sent == []


def test_an_entity_deleted_during_its_snapshot_does_not_fail_the_event():
    without_a2 = _answer([s for s in _status()["entities"] if s["entityId"] != "a2"])
    errors, sent = _run(Hub(_status("a2"), without_a2, snapshot_status={"a2": []}), _job(TaskType.GROUP_START), [_after()])
    assert (errors, len(sent)) == ([], 1)


def test_a_timeout_shorter_than_the_wait_for_cdc_says_so():
    errors, sent = _run(Hub(_status(idle=["a2"])), _job(TaskType.GROUP_START), [_after(timeout=30)])
    assert "a2 not running CDC yet" in errors[0]
    assert "up to 60 s" in errors[0]
    assert sent == []


def test_an_unreadable_snapshot_progress_is_asked_for_again():
    answers = [None, _error(500), {"a2": [{"isCompleted": True}]}]
    hub = Hub(_status("a2"), _status(idle=["a2"]), snapshot_status=lambda: answers.pop(0))
    errors, sent = _run(hub, _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, answers, len(sent)) == ([], [], 1)


def test_a_one_time_snapshot_leaves_its_entities_idle():
    errors, sent = _run(Hub(_status(idle=["a1", "a2"])), _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, sent) == ([], [(0, 2)])


def test_a_group_still_snapshotting_at_the_timeout_fails_the_event():
    hub = Hub(_status("a2", "b1", error="source table is locked"))
    errors, sent = _run(hub, _job(TaskType.GROUP_REDO), [_after(timeout=60)])
    assert errors == ["Chained event pos=0 (TaskType.PIPELINE_STOP) did not run: the group step before it did not end "
                      "within 60 s: still snapshotting a2 (source table is locked)"]
    assert sent == []
    assert hub.calls.count("entities-status") == 13


def test_a_refused_read_fails_the_event_at_once():
    hub = Hub(_error(404, "Pipeline with id p not found"))
    errors, sent = _run(hub, _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert errors[0].endswith("cannot be read (Core Hub answered 404: Pipeline with id p not found)")
    assert (sent, hub.calls) == ([], ["entities-summary", "entities-status"])


def test_the_groups_waited_for_are_those_of_the_preceding_chained_event():
    events = [_step(0, ExecutionMode.SYNC, TaskType.GROUP_SNAPSHOT, '["g2"]'),
              _step(1, ExecutionMode.SYNC, TaskType.PIPELINE_START, None)]
    errors, sent = _run(Hub(_status("a1", "b1"), _status("a1")), _job(TaskType.QUERY_STUDIO), events)
    assert errors == []
    assert sent == [(0, 0), (1, 3)]


def test_an_async_group_step_is_sent_before_its_end_is_looked_for():
    async def slow(event):
        for _ in range(50 if event.position == 0 else 0):
            await yield_to_loop(0)
        return True

    events = [_step(0, ExecutionMode.ASYNC, TaskType.GROUP_SNAPSHOT), _step(1, ExecutionMode.SYNC, TaskType.PIPELINE_START)]
    errors, sent = _run(Hub(_status()), _job(TaskType.PIPELINE_STOP), events, slow)
    assert errors == []
    assert sent == [(0, 0), (1, 2)]


@pytest.mark.parametrize("raises", [False, True])
def test_a_failed_async_group_step_stops_the_chain(raises):
    async def fail(event):
        if raises:
            raise RuntimeError("down")
        return event.position != 0

    events = [_step(0, ExecutionMode.ASYNC, TaskType.GROUP_STOP), _step(1, ExecutionMode.SYNC, TaskType.PIPELINE_START)]
    errors, sent = _run(Hub(_status()), _job(TaskType.PIPELINE_STOP), events, fail)
    not_run, step_failure = errors
    assert not_run.endswith("did not run: the group step before it failed")
    assert step_failure.startswith("An async event failed")
    assert 1 not in [pos for pos, _ in sent]


def test_the_timeout_covers_an_async_group_step_that_is_not_answered():
    async def wait():
        never = asyncio.get_running_loop().create_future()
        await ChainExecutionService()._wait_for_preceding_group_step(_step(0, ExecutionMode.ASYNC, TaskType.GROUP_STOP), never, 0)

    waiting = wait()
    with pytest.raises(chain_execution_service.PrecedingStepError, match="Core Hub has not answered it"):
        asyncio.run(waiting)


def test_the_startup_cleanup_removes_the_webhooks_of_older_releases_after_group_steps():
    hooks = [
        {"id": "chronos-sync-1", "enabledEvents": ["GROUP_SNAPSHOT_COMPLETED", "ENTITY_SNAPSHOT_FAILED"]},
        {"id": "chronos-sync-2", "enabledEvents": ["ENTITY_CDC_STOPPED"]},
        {"id": "chronos-platform-1", "enabledEvents": ["GROUP_CDC_STARTED"]},
        {"id": "customer", "enabledEvents": ["GROUP_CDC_STARTED"]},
    ]
    db = MagicMock()
    db.query.return_value.filter.return_value.all.side_effect = [[SimpleNamespace(id=1), SimpleNamespace(id=2)], [SimpleNamespace(id=1)]]
    put = AsyncMock(return_value=SimpleNamespace(status_code=200))
    with patch("gluesync_scheduler.db.database.SessionLocal", return_value=db), \
            patch.object(chain_execution_service, "_get_corehub_base", return_value="http://hub"), \
            patch.object(chain_execution_service, "_get_corehub_auth_headers", return_value={}), \
            patch.object(chain_execution_service, "_get_webhook_list", AsyncMock(return_value=SimpleNamespace(status_code=200, json=lambda: hooks))), \
            patch.object(chain_execution_service, "_put_webhook_list", put), \
            patch.object(chain_execution_service.chain_execution_service, "_webhook_list_lock", None):
        assert asyncio.run(ChainExecutionService.cleanup_stale_webhooks()) == 1
    assert put.call_args[0][1] == hooks[1:]


@pytest.mark.parametrize("task_type", GROUP_STEPS)
def test_no_webhook_is_registered_for_a_group_step(task_type):
    svc = ChainExecutionService()
    with patch.object(svc, "_register_corehub_webhook", AsyncMock(return_value="id")) as register:
        asyncio.run(svc._register_webhooks_batch([_after()], task_type))
    register.assert_not_called()
