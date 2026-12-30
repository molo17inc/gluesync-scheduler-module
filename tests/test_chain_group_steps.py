#!/usr/bin/env python3
"""A sync chained event after a group step: Core Hub raises no GROUP_* event, so the chain reads when the
group's snapshot is over from the entity status."""

import asyncio
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.models.models import ExecutionMode, TaskType
from gluesync_scheduler.services import chain_execution_service
from gluesync_scheduler.services.chain_execution_service import ChainExecutionService

SNAPSHOT_STEPS = [TaskType.GROUP_START, TaskType.GROUP_SNAPSHOT, TaskType.GROUP_REDO]
GROUP_STEPS = [*SNAPSHOT_STEPS, TaskType.GROUP_STOP]
UNREADABLE = {"status": "error", "status_code": 500, "message": "down"}


def _answer(entries):
    """What fetch_core_hub returns for a JSON array."""
    return {"status": "success", "status_code": 200, "entities": entries}


ENTITIES = _answer([
    {"entity": {"entityId": "a1", "entityName": "small", "groupId": "g1"}},
    {"entity": {"entityId": "a2", "entityName": "large", "groupId": "g1"}},
    {"entity": {"entityId": "b1", "entityName": "other", "groupId": "g2"}},
    {"entity": {"entityId": "n1", "entityName": "never started", "groupId": "g1"}},
])


def _status(*migrating):
    """entities-status: n1 was never started, so Core Hub does not list it."""
    return _answer([
        {"entityId": e, "isSyncActive": False, "isMigrationActive": e in migrating} for e in ("a1", "a2", "b1")
    ])


class Hub:
    """Answers the entity list, then the given status answers in order (the last one repeats)."""

    def __init__(self, *statuses, entities=(ENTITIES,)):
        self.answers = {"entities": list(entities), "entities-status": list(statuses)}
        self.calls = []

    def fetch(self, path, *_args, **_kwargs):
        kind = path.rsplit("/", 1)[1]
        assert path == f"/pipelines/p/{kind}"
        self.calls.append(kind)
        answers = self.answers[kind]
        return answers.pop(0) if len(answers) > 1 else answers[0]


def _step(pos, mode, task_type, group_ids='["g1"]', timeout=5):
    return SimpleNamespace(id=pos + 1, position=pos, task_type=task_type, execution_mode=mode, pipeline_id="p",
                           group_ids=group_ids, webhook_timeout_seconds=timeout)


def _run(hub, job, events, execute=None):
    """Runs the chain; returns its errors, the positions of the events sent, and when each was sent (hub calls so far)."""
    svc = ChainExecutionService()
    sent, errors = [], []

    async def record(event, _db=None):
        ok = True if execute is None else await execute(event)
        sent.append((event.position, len(hub.calls)))
        return ok

    with patch.object(CoreHubClient, "_instance", None), \
            patch.object(CoreHubClient, "__init__", return_value=None), \
            patch.object(CoreHubClient, "fetch_core_hub", side_effect=hub.fetch), \
            patch.object(chain_execution_service, "_GROUP_POLL_SECONDS", 0.01, create=True), \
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
    assert hub.calls == ["entities"] + ["entities-status"] * 3


def test_every_group_of_the_step_is_waited_for():
    errors, sent = _run(Hub(_status("b1"), _status()), _job(TaskType.GROUP_SNAPSHOT, '["g1", "g2"]'), [_after()])
    assert (errors, sent) == ([], [(0, 3)])


def test_the_snapshot_of_another_group_does_not_hold_the_chain():
    errors, sent = _run(Hub(_status("b1")), _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, sent) == ([], [(0, 2)])


def test_an_unreadable_status_is_not_taken_for_the_end_of_the_snapshot():
    hub = Hub(_status("a1"), UNREADABLE, None, _status("a1"), _status(), entities=(UNREADABLE, ENTITIES))
    errors, sent = _run(hub, _job(TaskType.GROUP_SNAPSHOT), [_after()])
    assert (errors, sent) == ([], [(0, 7)])


def test_a_group_still_snapshotting_at_the_timeout_fails_the_event():
    errors, sent = _run(Hub(_status("a2")), _job(TaskType.GROUP_REDO), [_after(timeout=1)])
    assert len(errors) == 1
    assert sent == []


def test_the_groups_waited_for_are_those_of_the_preceding_chained_event():
    events = [_step(0, ExecutionMode.SYNC, TaskType.GROUP_SNAPSHOT, '["g2"]'),
              _step(1, ExecutionMode.SYNC, TaskType.PIPELINE_START, None)]
    errors, sent = _run(Hub(_status("a1", "b1"), _status("a1")), _job(TaskType.QUERY_STUDIO), events)
    assert errors == []
    assert sent == [(0, 0), (1, 3)]


def test_an_async_group_step_is_sent_before_its_end_is_looked_for():
    async def slow(event):
        await asyncio.sleep(0.05 if event.position == 0 else 0)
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
    assert len(errors) == 1
    assert 1 not in [pos for pos, _ in sent]


@pytest.mark.parametrize("task_type", GROUP_STEPS)
def test_no_webhook_is_registered_for_a_group_step(task_type):
    svc = ChainExecutionService()
    with patch.object(svc, "_register_corehub_webhook", AsyncMock(return_value="id")) as register:
        asyncio.run(svc._register_webhooks_batch([_after()], task_type))
    register.assert_not_called()
