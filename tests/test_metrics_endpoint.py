#!/usr/bin/env python3
"""Tests for the unauthenticated GET /metrics Prometheus endpoint and its recorders."""

import os
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import requests
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from prometheus_client.parser import text_string_to_metric_families

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import health as health_module
from gluesync_scheduler.core import metrics as m
from gluesync_scheduler.models.models import ExecutionMode, TaskType


def _value(name, labels=None):
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


@pytest.fixture
def client():
    from gluesync_scheduler.core.app import app

    return TestClient(app, raise_server_exceptions=False)


def _scrape(client, running=True, connected=True, jobs=2):
    service = MagicMock()
    service.scheduler.running = running
    service.scheduler.get_jobs.return_value = [object()] * jobs
    sdk = MagicMock()
    sdk.client.is_connected = connected
    with patch.object(health_module, "scheduler_service", service), \
            patch.object(health_module, "gluesync_sdk_client", sdk):
        return client.get("/metrics")


def _families(text):
    return {f.name: f for f in text_string_to_metric_families(text)}


def test_metrics_is_public_and_prometheus_formatted(client):
    response = _scrape(client)

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    families = _families(response.text)
    for name in (
        "chronos_build_info",
        "chronos_start_time_seconds",
        "chronos_scheduler_running",
        "chronos_scheduler_registered_jobs",
        "chronos_corehub_connected",
        "chronos_job_runs",
        "chronos_job_run_duration_seconds",
        "chronos_corehub_requests",
    ):
        assert name in families, name


def test_process_state_gauges_follow_scheduler_and_sdk(client):
    up = _families(_scrape(client, running=True, connected=True, jobs=4).text)
    assert up["chronos_scheduler_running"].samples[0].value == 1.0
    assert up["chronos_scheduler_registered_jobs"].samples[0].value == 4.0
    assert up["chronos_corehub_connected"].samples[0].value == 1.0

    down = _families(_scrape(client, running=False, connected=False).text)
    assert down["chronos_scheduler_running"].samples[0].value == 0.0
    assert down["chronos_scheduler_registered_jobs"].samples[0].value == 0.0
    assert down["chronos_corehub_connected"].samples[0].value == 0.0


def test_metrics_not_published_under_api(client):
    assert client.get("/api/metrics").status_code in (401, 403, 404, 405)


def test_record_job_run_counts_and_times():
    labels = {"task_type": "pipeline_start", "trigger": "manual", "outcome": "success"}
    before = _value("chronos_job_runs_total", labels)
    count_before = _value("chronos_job_run_duration_seconds_count", {"task_type": "pipeline_start", "outcome": "success"})

    m.record_job_run(TaskType.PIPELINE_START, True, m.OUTCOME_SUCCESS, 1.5)

    assert _value("chronos_job_runs_total", labels) == before + 1
    assert _value("chronos_job_run_duration_seconds_count", {"task_type": "pipeline_start", "outcome": "success"}) == count_before + 1


def test_record_job_run_labels_schedule_trigger_and_clamps_negative_duration():
    labels = {"task_type": "maintenance", "trigger": "schedule", "outcome": "failure"}
    before = _value("chronos_job_runs_total", labels)
    m.record_job_run("maintenance", False, m.OUTCOME_FAILURE, -3)
    assert _value("chronos_job_runs_total", labels) == before + 1


def test_chain_trigger_and_corehub_recorders():
    run_before = _value("chronos_chain_runs_total", {"outcome": "failure"})
    m.record_chain_run(False)
    assert _value("chronos_chain_runs_total", {"outcome": "failure"}) == run_before + 1

    step = {"task_type": "entity_snapshot", "mode": "sync", "outcome": "success"}
    step_before = _value("chronos_chain_steps_total", step)
    m.record_chain_step(TaskType.ENTITY_SNAPSHOT, ExecutionMode.SYNC, True)
    assert _value("chronos_chain_steps_total", step) == step_before + 1

    t_before = _value("chronos_chain_sync_wait_timeouts_total")
    m.record_chain_sync_wait_timeout()
    assert _value("chronos_chain_sync_wait_timeouts_total") == t_before + 1

    fire = {"source": "http", "outcome": "error"}
    fire_before = _value("chronos_trigger_flow_fires_total", fire)
    m.record_trigger_fire("http", m.OUTCOME_ERROR, 0.2)
    assert _value("chronos_trigger_flow_fires_total", fire) == fire_before + 1

    req = {"method": "POST", "status": "5xx"}
    req_before = _value("chronos_corehub_requests_total", req)
    m.record_corehub_request("post", m.status_class(503), 0.05)
    assert _value("chronos_corehub_requests_total", req) == req_before + 1

    retry_before = _value("chronos_corehub_retries_total", {"reason": "unavailable"})
    m.record_corehub_retry("unavailable")
    assert _value("chronos_corehub_retries_total", {"reason": "unavailable"}) == retry_before + 1

    missed_before = _value("chronos_missed_runs_replayed_total")
    m.record_missed_run_replayed()
    assert _value("chronos_missed_runs_replayed_total") == missed_before + 1


def test_status_class():
    assert m.status_class(200) == "2xx"
    assert m.status_class(404) == "4xx"
    assert m.status_class(None) == "error"


def test_last_failed_semantics():
    now = 1_000.0
    assert m._last_failed(None, None) == 0.0
    assert m._last_failed(None, now) == 1.0
    assert m._last_failed(now, now - 10) == 0.0
    assert m._last_failed(now - 10, now) == 1.0


def test_epoch_treats_naive_datetimes_as_utc():
    naive = datetime(2026, 1, 1, 12, 0, 0)
    assert m._epoch(naive) == datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp()
    assert m._epoch(None) is None


def test_timed_measures_elapsed():
    with m.timed() as box:
        pass
    assert box[0] >= 0.0


def _job(**kwargs):
    defaults = dict(
        id=7,
        name="nightly snapshot",
        task_type=TaskType.PIPELINE_SNAPSHOT,
        pipeline_id="p1",
        enabled=True,
        last_run=None,
        last_successful_run=None,
        last_run_error_time=None,
        next_run=None,
    )
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


def _flow(**kwargs):
    defaults = dict(
        id=3,
        name="on snapshot done",
        platform_event=None,
        enabled=True,
        last_triggered=None,
        last_successful_trigger=None,
        last_trigger_error_time=None,
    )
    defaults.update(kwargs)
    return SimpleNamespace(**defaults)


def _fake_session(jobs, flows):
    from gluesync_scheduler.models.models import ScheduledJob, TriggerFlow

    session = MagicMock()

    def query(model):
        q = MagicMock()
        q.all.return_value = jobs if model is ScheduledJob else flows
        return q

    session.query.side_effect = query
    return session


def test_schedule_and_flow_state_from_database(client):
    now = datetime.now(timezone.utc)
    jobs = [
        _job(
            last_run=now - timedelta(minutes=5),
            last_successful_run=now - timedelta(days=1),
            last_run_error_time=now - timedelta(minutes=5),
            next_run=now + timedelta(hours=1),
        ),
        _job(id=8, name="paused", enabled=False, next_run=now + timedelta(hours=2)),
    ]
    flows = [_flow(last_triggered=now, last_successful_trigger=now)]
    with patch("gluesync_scheduler.db.database.SessionLocal", return_value=_fake_session(jobs, flows)):
        families = _families(_scrape(client).text)

    def series(name):
        return {s.labels.get("schedule_id", s.labels.get("flow_id")): s.value for s in families[name].samples}

    assert series("chronos_schedule_enabled") == {"7": 1.0, "8": 0.0}
    assert series("chronos_schedule_last_run_failed") == {"7": 1.0, "8": 0.0}
    # Disabled schedules publish no next run
    assert set(series("chronos_schedule_next_run_timestamp_seconds")) == {"7"}
    assert set(series("chronos_schedule_last_success_timestamp_seconds")) == {"7"}
    sample = families["chronos_schedule_enabled"].samples[0]
    assert sample.labels["task_type"] == "pipeline_snapshot"
    assert sample.labels["pipeline_id"] == "p1"
    assert sample.labels["schedule_name"] == "nightly snapshot"

    assert series("chronos_trigger_flow_enabled") == {"3": 1.0}
    assert series("chronos_trigger_flow_last_fire_failed") == {"3": 0.0}
    assert families["chronos_trigger_flow_enabled"].samples[0].labels["platform_event"] == "http"


def test_database_failure_does_not_break_the_scrape(client):
    with patch("gluesync_scheduler.db.database.SessionLocal", side_effect=RuntimeError("db down")):
        response = _scrape(client)
    assert response.status_code == 200
    assert "chronos_scheduler_running" in response.text


def test_corehub_client_records_each_http_call(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    ok = MagicMock(status_code=200)
    monkeypatch.setattr(CoreHubClient, "_send", staticmethod(lambda *a, **k: ok))
    before = _value("chronos_corehub_requests_total", {"method": "GET", "status": "2xx"})
    assert CoreHubClient._do_request("GET", "https://hub/x", {}, None, None, False) is ok
    assert _value("chronos_corehub_requests_total", {"method": "GET", "status": "2xx"}) == before + 1

    def boom(*_a, **_k):
        raise requests.exceptions.Timeout()

    monkeypatch.setattr(CoreHubClient, "_send", staticmethod(boom))
    t_before = _value("chronos_corehub_requests_total", {"method": "POST", "status": "timeout"})
    with pytest.raises(requests.exceptions.Timeout):
        CoreHubClient._do_request("POST", "https://hub/x", {}, None, None, False)
    assert _value("chronos_corehub_requests_total", {"method": "POST", "status": "timeout"}) == t_before + 1

    def crash(*_a, **_k):
        raise ValueError("bad")

    monkeypatch.setattr(CoreHubClient, "_send", staticmethod(crash))
    e_before = _value("chronos_corehub_requests_total", {"method": "PUT", "status": "error"})
    with pytest.raises(ValueError):
        CoreHubClient._do_request("PUT", "https://hub/x", {}, None, None, False)
    assert _value("chronos_corehub_requests_total", {"method": "PUT", "status": "error"}) == e_before + 1


def test_send_returns_none_for_unsupported_method():
    from gluesync_scheduler.core.play_pause import CoreHubClient

    assert CoreHubClient._send("PATCH", "https://hub/x", {}, None, None, False) is None


# ---------------------------------------------------------------------------
# Wiring: the services call the recorders where the work happens
# ---------------------------------------------------------------------------

def _job_service_with(job):
    from gluesync_scheduler.services.job_service import JobService

    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = job
    return JobService(db)


def _runnable_job(task_type=TaskType.PIPELINE_START, group_ids=None):
    return SimpleNamespace(
        id=11, name="n", task_type=task_type, pipeline_id="p", entity_ids=None,
        group_ids=group_ids, with_snapshot=False, snapshot_write_method="UPSERT",
        last_run=None, last_successful_run=None, last_error_message=None, last_run_error_time=None,
        missed_run_at=None, missed_run_succeeded=None, enabled=True, next_run=None,
    )


def test_run_job_records_success_and_failure():
    job = _runnable_job()
    service = _job_service_with(job)
    ok = {"task_type": "pipeline_start", "trigger": "schedule", "outcome": "success"}
    ko = {"task_type": "pipeline_start", "trigger": "manual", "outcome": "failure"}
    ok_before, ko_before = _value("chronos_job_runs_total", ok), _value("chronos_job_runs_total", ko)

    with patch.object(service, "_execute_job_logic", return_value=(True, "done", None)), \
            patch.object(service, "_start_chain_thread"):
        assert service.run_job(11)["success"] is True
    with patch.object(service, "_execute_job_logic", return_value=(False, "nope", None)):
        assert service.run_job(11, manual=True)["success"] is False

    assert _value("chronos_job_runs_total", ok) == ok_before + 1
    assert _value("chronos_job_runs_total", ko) == ko_before + 1


def test_run_job_records_error_when_the_logic_raises():
    from fastapi import HTTPException

    service = _job_service_with(_runnable_job())
    labels = {"task_type": "pipeline_start", "trigger": "schedule", "outcome": "error"}
    before = _value("chronos_job_runs_total", labels)
    with patch.object(service, "_execute_job_logic", side_effect=RuntimeError("boom")):
        with pytest.raises(HTTPException):
            service.run_job(11)
    assert _value("chronos_job_runs_total", labels) == before + 1


def test_run_job_records_failure_for_group_task_without_groups():
    service = _job_service_with(_runnable_job(task_type=TaskType.GROUP_START, group_ids="[]"))
    labels = {"task_type": "group_start", "trigger": "schedule", "outcome": "failure"}
    before = _value("chronos_job_runs_total", labels)
    assert service.run_job(11)["success"] is False
    assert _value("chronos_job_runs_total", labels) == before + 1


@pytest.mark.asyncio
async def test_chain_records_run_steps_and_sync_timeout():
    from gluesync_scheduler.services.chain_execution_service import ChainExecutionService

    svc = ChainExecutionService()
    events = [
        SimpleNamespace(id=1, position=0, task_type=TaskType.PIPELINE_EXIT_MAINTENANCE, execution_mode=ExecutionMode.ASYNC, pipeline_id="p"),
        SimpleNamespace(id=2, position=1, task_type=TaskType.ENTITY_SNAPSHOT, execution_mode=ExecutionMode.SYNC, pipeline_id="p", webhook_timeout_seconds=1),
    ]
    db = MagicMock()
    db.query.return_value.filter.return_value.order_by.return_value.all.return_value = events
    parent = SimpleNamespace(id=5, name="parent", task_type=TaskType.PIPELINE_START)

    async_step = {"task_type": "pipeline_exit_maintenance", "mode": "async", "outcome": "success"}
    sync_step = {"task_type": "entity_snapshot", "mode": "sync", "outcome": "failure"}
    before = (
        _value("chronos_chain_steps_total", async_step),
        _value("chronos_chain_steps_total", sync_step),
        _value("chronos_chain_runs_total", {"outcome": "failure"}),
        _value("chronos_chain_sync_wait_timeouts_total"),
    )

    async def never_called_back(*_a, **_k):
        return False

    with patch.object(svc, "_execute_chained_event", return_value=True), \
            patch.object(svc, "_wait_for_webhook", side_effect=never_called_back), \
            patch.object(svc, "_open_sync_listening_window", return_value=[]), \
            patch.object(svc, "_close_sync_listening_window", return_value=None), \
            patch.object(svc, "_persist_chain_errors"):
        result = await svc.execute_chain(parent, db)

    assert result["success"] is False
    assert _value("chronos_chain_steps_total", async_step) == before[0] + 1
    assert _value("chronos_chain_steps_total", sync_step) == before[1] + 1
    assert _value("chronos_chain_runs_total", {"outcome": "failure"}) == before[2] + 1
    assert _value("chronos_chain_sync_wait_timeouts_total") == before[3] + 1


@pytest.mark.asyncio
async def test_trigger_fire_records_outcome_and_exception():
    from gluesync_scheduler.services import trigger_flow_service as tfs

    flow = SimpleNamespace(id=9, routing=None, last_triggered=None, last_successful_trigger=None, last_error_message=None)
    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = flow
    db.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
    service = tfs.TriggerFlowService(db)

    ok = {"source": "manual", "outcome": "success"}
    err = {"source": "manual", "outcome": "error"}
    ok_before, err_before = _value("chronos_trigger_flow_fires_total", ok), _value("chronos_trigger_flow_fires_total", err)

    with patch.object(service, "_record_execution_log"), \
            patch.object(tfs.chain_execution_service, "execute_trigger_flow", return_value=True):
        assert (await service.fire(9))[0] is True
    with patch.object(service, "_record_execution_log"), patch.object(service, "_record_error"), \
            patch.object(tfs.chain_execution_service, "execute_trigger_flow", side_effect=RuntimeError("x")):
        assert (await service.fire(9))[0] is False

    assert _value("chronos_trigger_flow_fires_total", ok) == ok_before + 1
    assert _value("chronos_trigger_flow_fires_total", err) == err_before + 1
