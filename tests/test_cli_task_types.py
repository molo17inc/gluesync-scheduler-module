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

The command line runner (cli/job_runner.py) has a route for every task type, and waits as long as the schedule.

Maintenance and group jobs are run here both ways, by the schedule (JobService) and by the command,
against the real internal routes with only the calls to Core Hub replaced: they must send the same
commands.
"""

import asyncio
import json
import os
from types import SimpleNamespace

import pytest

from gluesync_scheduler.models.models import ScheduledJob, TaskType

BASE_URL = "http://127.0.0.1:8000/api"
GROUPS = ["g1", "g2"]
REDO_COMMANDS = ["sync/stop-group", "sync/redo-group"] * 2
GROUP_TASK_TYPES = [TaskType.GROUP_START, TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT]


@pytest.fixture
def runner(monkeypatch):
    # The runner sets DATA_DIR when it is loaded: the value is put back after the test
    monkeypatch.setenv("DATA_DIR", os.environ.get("DATA_DIR", "./data"))
    from gluesync_scheduler.cli import job_runner
    return job_runner


@pytest.fixture
def hub(monkeypatch):
    """Core Hub stand-in: the commands it received, and the answer it gives."""
    from gluesync_scheduler.core.play_pause import CoreHubClient

    state = SimpleNamespace(calls=[], answer={"status": "OK"})

    def fake_fetch(self, path, method="GET", body=None, params=None, **kwargs):
        state.calls.append((method, path, params))
        if method == "GET":  # the entities a redo waits for
            return {"status": "success", "status_code": 200, "entities": []}
        return state.answer

    monkeypatch.setenv("GLUESYNC_HOST", "http://core-hub.test:1717")
    monkeypatch.setattr(CoreHubClient, "_instance", None)
    monkeypatch.setattr(CoreHubClient, "_discovered_url", None)
    monkeypatch.setattr(CoreHubClient, "fetch_core_hub", fake_fetch)
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    return state


@pytest.fixture
def internal_api(monkeypatch, runner):
    """Routes the calls to Chronos's own API into the app, guard included; returns the calls made."""
    from fastapi.testclient import TestClient

    from gluesync_scheduler.core.app import app

    monkeypatch.setenv("CHRONOS_INTERNAL_TOKEN", "test-internal-token")
    client = TestClient(app, raise_server_exceptions=False, client=("127.0.0.1", 50000))
    posted = []

    def _send(url, json=None, headers=None, timeout=None, **kwargs):
        posted.append(SimpleNamespace(url=url, json=json, timeout=timeout))
        return client.post(url[url.index("/api/"):], json=json, headers=headers)

    monkeypatch.setattr(runner.requests, "post", _send)
    monkeypatch.setattr(runner.requests, "request", lambda method, url, **kwargs: _send(url, **kwargs))
    return posted


def _job(task_type, **fields):
    values = {
        "id": 7, "name": "job", "task_type": task_type, "cron_expression": "0 3 * * *", "pipeline_id": "p1",
        "enabled": True, "command": "pending", "cron_job_identifier": "gluesync_job_x",
        "snapshot_write_method": "UPSERT", **fields,
    }
    return ScheduledJob(**values)


def _run_scheduled(job):
    from gluesync_scheduler.services.job_service import JobService

    success, _, _ = JobService(None)._execute_job_logic(job)
    return success


def _action(runner, task_type):
    endpoint = runner._endpoint_for_job(BASE_URL, _job(task_type))
    assert endpoint is not None, f"{task_type} has no endpoint in the runner"
    prefix = f"{BASE_URL}/pipelines/p1/"
    assert endpoint.startswith(prefix)
    return endpoint[len(prefix):]


@pytest.mark.parametrize("task_type", list(TaskType))
def test_every_task_type_has_an_internal_route(runner, task_type):
    from gluesync_scheduler.core.app import app

    path = "/api/pipelines/{pipeline_id}/" + _action(runner, task_type)
    assert path in {route.path for route in app.routes}


@pytest.mark.parametrize("task_type", list(TaskType))
def test_the_runner_and_the_chains_use_the_same_route(runner, task_type):
    from gluesync_scheduler.services.chain_execution_service import _task_type_to_action

    assert _action(runner, task_type) == _task_type_to_action(task_type)


@pytest.mark.parametrize("task_type,fields,commands", [
    (TaskType.PIPELINE_ENTER_MAINTENANCE, {}, ["maintenance/enter"]),
    (TaskType.PIPELINE_EXIT_MAINTENANCE, {}, ["maintenance/exit"]),
    (TaskType.GROUP_START, {"group_ids": json.dumps(GROUPS)}, ["sync/start-group"] * 2),
    (TaskType.GROUP_START,
     {"group_ids": json.dumps(GROUPS), "with_snapshot": True, "snapshot_write_method": "INSERT"},
     ["sync/start-group"] * 2),
    (TaskType.GROUP_STOP, {"group_ids": json.dumps(GROUPS)}, ["sync/stop-group"] * 2),
    (TaskType.GROUP_SNAPSHOT, {"group_ids": json.dumps(GROUPS), "snapshot_write_method": "INSERT"},
     ["sync/stop-group", "sync/one-time-snapshot-group"] * 2),
    (TaskType.GROUP_REDO, {"group_ids": json.dumps(GROUPS)}, REDO_COMMANDS),
    (TaskType.GROUP_REDO,
     {"group_ids": json.dumps(GROUPS), "with_snapshot": True, "snapshot_write_method": "INSERT"},
     REDO_COMMANDS),
])
def test_the_command_sends_core_hub_what_the_schedule_sends(runner, hub, internal_api, task_type, fields, commands):
    assert _run_scheduled(_job(task_type, **fields)) is True
    scheduled = list(hub.calls)
    hub.calls.clear()

    assert runner.execute_job(_job(task_type, **fields)) is True

    assert hub.calls == scheduled
    sent = [path for _, path, _ in hub.calls if "/commands/" in path]
    assert sent == [f"/pipelines/p1/commands/{command}" for command in commands]


@pytest.mark.parametrize("with_snapshot", [False, True])
def test_a_chained_group_redo_follows_its_with_snapshot(hub, internal_api, caplog, with_snapshot):
    from gluesync_scheduler.models.models import ExecutionMode
    from gluesync_scheduler.services.chain_execution_service import ExecutableEvent, chain_execution_service

    event = ExecutableEvent(
        id=1, position=0, task_type=TaskType.GROUP_REDO, pipeline_id="p1", entity_ids=None, group_ids='["g1"]',
        with_snapshot=with_snapshot, snapshot_write_method="UPSERT", execution_mode=ExecutionMode.ASYNC,
    )
    assert asyncio.run(chain_execution_service._execute_chained_event(event)) is True
    redo = [params for _, path, params in hub.calls if path.endswith("/redo-group")]
    assert [params["withSnapshot"] for params in redo] == [str(with_snapshot).lower()]
    assert ("runs without a snapshot" in caplog.text) is not with_snapshot


@pytest.mark.parametrize("task_type", [
    TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE, *GROUP_TASK_TYPES,
])
def test_a_refusal_of_core_hub_fails_the_command(runner, hub, internal_api, task_type):
    hub.answer = {"status": "error", "status_code": 409, "message": "refused"}
    assert runner.execute_job(_job(task_type, group_ids=json.dumps(GROUPS))) is False
    assert hub.calls


@pytest.mark.parametrize("task_type", GROUP_TASK_TYPES)
def test_a_group_job_without_groups_fails_and_sends_nothing(runner, hub, internal_api, task_type):
    assert runner.execute_job(_job(task_type, group_ids=None)) is False
    assert internal_api, "the internal route answers, not the runner"
    assert hub.calls == []


@pytest.mark.parametrize("task_type", list(TaskType))
def test_the_command_waits_as_long_as_the_schedule(runner, monkeypatch, task_type):
    """Giving up earlier reports a failure for a command Core Hub may still apply."""
    monkeypatch.setenv("SCHEDULER_INTERNAL_HTTP_TIMEOUT", "1234")
    monkeypatch.setenv("SCHEDULER_BRAIN_REINDEX_TIMEOUT_SECONDS", "600")
    _, timeout = runner._payload_for_job(_job(task_type, agent_alias="digest"), ["e1"], [])
    assert timeout >= 1234


@pytest.mark.parametrize("task_type,fields,targets", [
    (TaskType.GROUP_REDO, {"group_ids": json.dumps(["g1", "g2", "g3"])}, 3),
    (TaskType.ENTITY_REDO, {"entity_ids": json.dumps(["e1", "e2"])}, 2),
    (TaskType.PIPELINE_REDO, {}, 1),
])
def test_a_redo_is_waited_for_as_long_as_its_entities_may_take_to_pause(
        runner, hub, internal_api, monkeypatch, task_type, fields, targets):
    from gluesync_scheduler.models.models import ExecutionMode
    from gluesync_scheduler.services.chain_execution_service import ExecutableEvent, chain_execution_service

    event = ExecutableEvent(**{
        "id": 1, "position": 0, "task_type": task_type, "pipeline_id": "p1", "entity_ids": None, "group_ids": None,
        "with_snapshot": True, "snapshot_write_method": "UPSERT", "execution_mode": ExecutionMode.ASYNC, **fields})
    monkeypatch.setenv("ENTITY_START_TIMEOUT", "0")
    monkeypatch.setenv("CHRONOS_REDO_PAUSE_TIMEOUT", "300")
    monkeypatch.setenv("SCHEDULER_INTERNAL_HTTP_TIMEOUT", "900")
    runner.execute_job(_job(task_type, **fields))
    asyncio.run(chain_execution_service._execute_chained_event(event))
    if task_type != TaskType.GROUP_REDO:  # scheduled group jobs call Core Hub themselves
        _run_scheduled(_job(task_type, **fields))
    assert {call.timeout for call in internal_api} == {900 + 300 * targets}
