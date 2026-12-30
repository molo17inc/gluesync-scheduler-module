# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
GS-1495: run events reported to Core Hub, the initiator headers on Core Hub calls and the loop guard.
"""

import asyncio
import logging
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.core import run_context, run_reporter
from gluesync_scheduler.core.run_context import RunContext
from gluesync_scheduler.core.run_reporter import RunEventReporter
from gluesync_scheduler.db.database import Base
from gluesync_scheduler.models.models import ScheduledJob, TaskType, TriggerFlow, TriggerFlowEvent, ExecutionMode
from gluesync_scheduler.models.trigger_schemas import TriggerEventCreate, TriggerFlowCreate, TriggerFlowUpdate
from gluesync_scheduler.services import run_events

UTC = timezone.utc
JAPANESE = "夜間バックアップ後の再開"


class Recorder:
    """Stands in for the reporter: keeps the bodies (built by a callable source too)."""

    def __init__(self):
        self.bodies = []

    def report(self, source):
        body = source() if callable(source) else source
        if body:
            self.bodies.append(body)
        return True

    def events(self):
        return [b["event"] for b in self.bodies]


@pytest.fixture
def recorder(monkeypatch):
    rec = Recorder()
    monkeypatch.setattr(run_events, "reporter", rec)
    return rec


@pytest.fixture
def session_factory(monkeypatch):
    tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp.close()
    engine = create_engine(f"sqlite:///{tmp.name}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    factory = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    import gluesync_scheduler.db.database as db_module
    monkeypatch.setattr(db_module, "SessionLocal", factory)
    yield factory
    engine.dispose()
    os.unlink(tmp.name)


@pytest.fixture
def hub_client():
    """The CoreHubClient singleton without an instance-level fetch_core_hub another test may have left on it."""
    from gluesync_scheduler.core.play_pause import CoreHubClient
    client = CoreHubClient()
    client.__dict__.pop("fetch_core_hub", None)
    return client


def schedule_ctx(**kwargs):
    values = dict(run_id="run-1", kind="schedule", trigger="schedule", schedule_id="5", schedule_name="nightly",
                  task_type="pipeline_stop", pipeline_id="p1")
    values.update(kwargs)
    return RunContext(**values)


# ---------------------------------------------------------------------------
# Initiator headers
# ---------------------------------------------------------------------------

def test_headers_of_a_schedule_run():
    headers = run_context.initiator_headers(schedule_ctx())
    assert headers == {
        "X-Gluesync-Initiator-Type": "chronos",
        "X-Gluesync-Chronos-Trigger-Kind": "schedule",
        "X-Gluesync-Chronos-Schedule-Id": "5",
        "X-Gluesync-Chronos-Schedule-Name": "nightly",
        "X-Gluesync-Chronos-Run-Id": "run-1",
    }


def test_japanese_trigger_name_is_percent_encoded_and_survives():
    ctx = RunContext(run_id="r", kind="event", trigger="webhook", trigger_id="12", trigger_name=JAPANESE)
    headers = run_context.initiator_headers(ctx)
    encoded = headers["X-Gluesync-Chronos-Trigger-Name"]
    assert encoded.isascii()
    assert "%E5%A4%9C" in encoded
    assert "X-Gluesync-Chronos-Schedule-Id" not in headers
    back = run_context.context_from_headers(headers)
    assert back.trigger_name == JAPANESE
    assert back.kind == "event"
    assert back.trigger_id == "12"


def test_no_headers_outside_a_run_and_no_empty_values():
    assert run_context.initiator_headers() == {}
    headers = run_context.initiator_headers(schedule_ctx(schedule_name=""))
    assert "X-Gluesync-Chronos-Schedule-Name" not in headers
    assert all(headers.values())


@pytest.mark.parametrize("headers", [
    {},
    {"X-Gluesync-Initiator-Type": "user", "X-Gluesync-Chronos-Run-Id": "r", "X-Gluesync-Chronos-Trigger-Kind": "manual"},
    {"X-Gluesync-Initiator-Type": "chronos", "X-Gluesync-Chronos-Trigger-Kind": "manual"},
    {"X-Gluesync-Initiator-Type": "chronos", "X-Gluesync-Chronos-Run-Id": "r", "X-Gluesync-Chronos-Trigger-Kind": "bogus"},
    {"X-Gluesync-Initiator-Type": "chronos", "X-Gluesync-Chronos-Run-Id": "r\n", "X-Gluesync-Chronos-Trigger-Kind": "manual"},
])
def test_incomplete_or_foreign_headers_are_not_adopted(headers):
    assert run_context.context_from_headers(headers) is None


def test_as_chain_keeps_the_run():
    chained = schedule_ctx(catch_up_due_at=datetime(2026, 1, 1, tzinfo=UTC)).as_chain()
    assert chained.trigger == "chain"
    assert chained.run_id == "run-1"
    assert chained.catch_up_due_at is None


def test_internal_headers_carry_the_run():
    from gluesync_scheduler.core.internal_auth import INTERNAL_TOKEN_HEADER, internal_headers
    with run_context.use(schedule_ctx()):
        headers = internal_headers()
    assert headers["X-Gluesync-Chronos-Run-Id"] == "run-1"
    assert INTERNAL_TOKEN_HEADER in headers
    assert "X-Gluesync-Chronos-Run-Id" not in internal_headers()


def test_internal_route_adopts_the_run_only_with_the_internal_token():
    from fastapi import HTTPException
    from gluesync_scheduler.api.pipeline_router import verify_localhost
    from gluesync_scheduler.core.internal_auth import INTERNAL_TOKEN_HEADER, internal_token

    def request(headers):
        return SimpleNamespace(client=SimpleNamespace(host="127.0.0.1"), headers=headers,
                               query_params={}, state=SimpleNamespace())

    run_headers = run_context.initiator_headers(schedule_ctx(schedule_name=JAPANESE))

    async def adopted(headers):
        await verify_localhost(request(headers))
        return run_context.current()

    ctx = asyncio.run(adopted({**run_headers, INTERNAL_TOKEN_HEADER: internal_token()}))
    assert ctx.run_id == "run-1"
    assert ctx.schedule_name == JAPANESE
    adoption = adopted(run_headers)
    with pytest.raises(HTTPException):
        asyncio.run(adoption)


def test_core_hub_call_carries_the_run_headers(hub_client):
    from gluesync_scheduler.core.play_pause import CoreHubClient
    client = hub_client
    sent = {}

    def fake_do_request(method, url, headers, body, params, verify, timeout=None):
        sent.update(headers)
        return SimpleNamespace(status_code=200, text="{}", json=lambda: {}, headers={})

    with patch.object(CoreHubClient, "_prepare_request", return_value=("https://hub/pipelines/p1/commands/sync/stop", {"Authorization": "Bearer x"}, True)), \
            patch.object(CoreHubClient, "_do_request", side_effect=fake_do_request):
        with run_context.use(schedule_ctx(schedule_name=JAPANESE)):
            client.fetch_core_hub("/pipelines/p1/commands/sync/stop", method="POST")
        assert sent["X-Gluesync-Chronos-Run-Id"] == "run-1"
        assert sent["X-Gluesync-Chronos-Schedule-Name"].isascii()
        assert sent["Authorization"] == "Bearer x"
        sent.clear()
        client.fetch_core_hub("/pipelines/p1", method="GET")
        assert "X-Gluesync-Initiator-Type" not in sent


def hub_response(status_code, text="", headers=None, data=None):
    return SimpleNamespace(status_code=status_code, text=text, headers=headers or {}, json=lambda: data)


def test_post_run_event_skips_the_command_machinery(caplog, hub_client):
    import requests
    from gluesync_scheduler.core.play_pause import CoreHubClient
    empty_accept = hub_response(202)
    refused = hub_response(403, "Forbidden", data={"message": "wrong role"})
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value="https://hub"), \
            patch.object(CoreHubClient, "_peek_token", return_value="tok"), \
            patch.object(CoreHubClient, "_prepare_request", side_effect=AssertionError("command path")), \
            patch.object(CoreHubClient, "_acquire_token", side_effect=AssertionError("token path")), \
            patch.object(CoreHubClient, "_handle_unauthorized", side_effect=AssertionError("refresh")), \
            patch.object(CoreHubClient, "_do_request", side_effect=[empty_accept, refused, requests.exceptions.Timeout()]) as send:
        with caplog.at_level(logging.INFO):
            accepted = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
            forbidden = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
            timed_out = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
    assert accepted == {"outcome": "answered", "status_code": 202, "message": "", "recognised": False}
    assert forbidden["status_code"] == 403
    assert forbidden["message"] == "wrong role"
    assert timed_out["outcome"] == "timeout"
    assert "may still be applied" not in timed_out["message"]
    assert send.call_args_list[0].args[2]["Authorization"] == "Bearer tok"
    assert caplog.records == []


def test_post_run_event_without_url_or_token(hub_client):
    from gluesync_scheduler.core.play_pause import CoreHubClient
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value=None):
        assert hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)["outcome"] == "no_url"
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value="https://hub"), \
            patch.object(CoreHubClient, "_peek_token", return_value=None):
        assert hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)["outcome"] == "no_token"


def test_peek_token_is_quiet_and_never_reinitialises(hub_client, caplog):
    from gluesync_scheduler.core import play_pause
    sdk = SimpleNamespace(is_initialized=True, token="abc", initialize=MagicMock())
    with patch.object(play_pause, "gluesync_sdk_client", sdk), caplog.at_level(logging.DEBUG):
        assert hub_client._peek_token() == "abc"
        sdk.is_initialized = False
        assert hub_client._peek_token() is None
    sdk.initialize.assert_not_called()
    assert caplog.records == []


def test_failures_dropped_by_the_run_event_post_leave_a_debug_line(hub_client, caplog):
    from gluesync_scheduler.core import play_pause

    class BrokenSdk:
        @property
        def is_initialized(self):
            raise RuntimeError("sdk broke")

    unreadable = SimpleNamespace(headers={"Content-Type": "application/json"}, json=MagicMock(side_effect=ValueError("bad body")))
    with patch.object(play_pause, "gluesync_sdk_client", BrokenSdk()), caplog.at_level(logging.DEBUG):
        assert hub_client._peek_token() is None
        assert play_pause._is_run_event_reply(unreadable) is False
    assert [r.levelno for r in caplog.records] == [logging.DEBUG, logging.DEBUG]
    assert "sdk broke" in caplog.text
    assert "bad body" in caplog.text


def test_post_run_event_retries_a_401_once_with_a_changed_token(hub_client):
    from gluesync_scheduler.core.play_pause import CoreHubClient
    unauthorized = hub_response(401, "Unauthorized")
    accepted = hub_response(202)
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value="https://hub"), \
            patch.object(CoreHubClient, "_peek_token", side_effect=["old", "new"]), \
            patch.object(CoreHubClient, "_do_request", side_effect=[unauthorized, accepted]) as send:
        result = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
    assert result["status_code"] == 202
    assert send.call_args_list[1].args[2]["Authorization"] == "Bearer new"
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value="https://hub"), \
            patch.object(CoreHubClient, "_peek_token", return_value="same"), \
            patch.object(CoreHubClient, "_do_request", side_effect=[unauthorized]) as send_once:
        result = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
    assert result["status_code"] == 401
    assert send_once.call_count == 1


def test_pipeline_manager_executor_keeps_the_run():
    from gluesync_scheduler.core.play_pause import PipelineManager
    seen = []
    manager = PipelineManager.__new__(PipelineManager)
    manager.client = MagicMock()
    manager.client.stop_pipeline.side_effect = lambda pipeline_id: seen.append(run_context.current()) or True

    async def run():
        with run_context.use(schedule_ctx()):
            return await manager.pause_pipeline("p1")

    assert asyncio.run(run()) is True
    assert seen
    assert seen[0].run_id == "run-1"


def test_chain_webhook_registration_carries_the_run():
    from gluesync_scheduler.services import chain_execution_service as ces
    with patch("gluesync_scheduler.core.play_pause.CoreHubClient._get_current_token", return_value=("tok", True)):
        with run_context.use(schedule_ctx().as_chain()):
            headers = ces._get_corehub_auth_headers()
    assert headers["X-Gluesync-Chronos-Trigger-Kind"] == "chain"


# ---------------------------------------------------------------------------
# Reporter
# ---------------------------------------------------------------------------

class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_ENABLED", "true")
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_RETRY_AFTER", "600")


def body(event="started", run_id="r"):
    return {"event": event, "run": {"runId": run_id}}


def answered(status_code, message=""):
    return {"outcome": "answered", "status_code": status_code, "message": message}


def test_report_is_posted_in_the_background(enabled):
    posted = []
    reporter = RunEventReporter(post=lambda b, timeout: posted.append((b, timeout)) or answered(202))
    assert reporter.report(body()) is True
    assert reporter.flush()
    assert posted == [(body(), 5.0)]
    reporter.shutdown()


def test_disabled_reports_nothing(monkeypatch):
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_ENABLED", "false")
    post = MagicMock()
    reporter = RunEventReporter(post=post)
    assert reporter.report(body()) is False
    post.assert_not_called()


@pytest.mark.parametrize("status_code", [404, 405, 501])
def test_older_core_hub_backs_off_and_logs_once(enabled, caplog, status_code):
    clock = Clock()
    post = MagicMock(return_value=answered(status_code, "Not Found"))
    reporter = RunEventReporter(post=post, clock=clock)
    with caplog.at_level(logging.INFO, logger="gluesync_scheduler.core.run_reporter"):
        reporter.report(body())
        reporter.flush()
        assert reporter.backing_off()
        assert reporter.report(body("completed", "r2")) is False
        clock.now += 601
        reporter.report(body("started", "r3"))
        reporter.flush()
    assert post.call_count == 2
    assert caplog.text.count("has no run-events endpoint") == 1
    assert all(r.levelno == logging.INFO for r in caplog.records)
    post.return_value = answered(202)
    clock.now += 601
    with caplog.at_level(logging.INFO, logger="gluesync_scheduler.core.run_reporter"):
        reporter.report(body("started", "r4"))
        reporter.flush()
    assert "accepts Chronos run events again" in caplog.text
    reporter.shutdown()


def test_timeout_or_refusal_never_backs_off_nor_raises(enabled, caplog):
    results = iter([
        {"outcome": "timeout", "status_code": None, "message": "no answer within 5 s"},
        answered(400, "run.taskType is required"),
        {"outcome": "no_url", "status_code": None, "message": "Core Hub URL unknown"},
        {"outcome": "exception", "status_code": None, "message": "connection reset"},
    ])
    reporter = RunEventReporter(post=lambda b, t: next(results))
    with caplog.at_level(logging.INFO):
        for run_id in ("a", "b", "c", "d"):
            reporter.report(body(run_id=run_id))
        reporter.flush()
    assert not reporter.backing_off()
    assert "did not answer in time" in caplog.text
    assert "may still be applied" not in caplog.text
    assert "HTTP 400" in caplog.text
    assert "run.taskType is required" in caplog.text
    assert "Core Hub URL unknown" in caplog.text
    assert "connection reset" in caplog.text
    assert max(r.levelno for r in caplog.records) == logging.WARNING
    reporter.shutdown()


@pytest.mark.parametrize("status_code, window", [(401, 60), (403, 600)])
def test_refused_token_backs_off_with_one_warning_per_window(enabled, caplog, status_code, window):
    clock = Clock()
    post = MagicMock(return_value=answered(status_code, "Forbidden"))
    reporter = RunEventReporter(post=post, clock=clock)
    with caplog.at_level(logging.INFO, logger="gluesync_scheduler.core.run_reporter"):
        reporter.report(body(run_id="a"))
        reporter.flush()
        clock.now += window - 1
        assert reporter.report(body(run_id="b")) is False
        clock.now += 2
        reporter.report(body(run_id="c"))
        reporter.flush()
    assert post.call_count == 2
    assert caplog.text.count("refused Chronos run events") == 2
    assert max(r.levelno for r in caplog.records) == logging.WARNING
    reporter.shutdown()


@pytest.mark.parametrize("outcome", ["no_url", "no_token"])
def test_missing_url_or_token_is_warned_once_per_window(enabled, caplog, outcome):
    clock = Clock()
    post = MagicMock(return_value={"outcome": outcome, "status_code": None, "message": "not yet"})
    reporter = RunEventReporter(post=post, clock=clock)
    with caplog.at_level(logging.INFO, logger="gluesync_scheduler.core.run_reporter"):
        for run_id in ("a", "b", "c"):
            reporter.report(body(run_id=run_id))
        reporter.flush()
        clock.now += 601
        reporter.report(body(run_id="d"))
        reporter.flush()
    assert caplog.text.count("Run events not sent") == 2
    assert not reporter.backing_off()
    reporter.shutdown()


def test_a_run_with_a_dropped_event_drops_its_later_events(enabled):
    posted = []

    def post(b, t):
        posted.append((b["run"]["runId"], b["event"]))
        return answered(400, "bad") if b["event"] == "started" and b["run"]["runId"] == "a" else answered(202)

    reporter = RunEventReporter(post=post)
    reporter.report(body("started", "a"))
    reporter.flush()
    assert reporter.report(body("completed", "a")) is False
    reporter.report(body("started", "b"))
    reporter.flush()
    assert posted == [("a", "started"), ("b", "started")]
    reporter.shutdown()


def test_shutdown_refuses_new_events_and_releases_the_queue(enabled):
    import threading
    gate = threading.Event()
    reporter = RunEventReporter(post=lambda b, t: gate.wait(5) and answered(202))
    for run_id in ("a", "b", "c"):
        reporter.report(body(run_id=run_id))
    reporter.shutdown()
    gate.set()
    assert reporter.flush(timeout=5)
    assert reporter.report(body(run_id="d")) is False


def test_a_failing_post_is_logged_not_raised(enabled, caplog):
    def boom(b, t):
        raise RuntimeError("network down")
    reporter = RunEventReporter(post=boom)
    with caplog.at_level(logging.ERROR):
        assert reporter.report(body()) is True
        assert reporter.flush()
    assert "Could not send a Chronos run event" in caplog.text
    reporter.shutdown()


def test_queue_is_bounded(enabled, monkeypatch):
    import threading
    gate = threading.Event()
    reporter = RunEventReporter(post=lambda b, t: gate.wait(5))
    monkeypatch.setattr(run_reporter, "MAX_PENDING_EVENTS", 2)
    assert reporter.report(body(run_id="a"))
    assert reporter.report(body(run_id="b"))
    assert reporter.report(body(run_id="c")) is False
    gate.set()
    assert reporter.flush()
    reporter.shutdown()
    reporter.shutdown()


def test_callable_source_returning_nothing_is_skipped(enabled):
    post = MagicMock()
    reporter = RunEventReporter(post=post)
    reporter.report(lambda: None)
    reporter.flush()
    post.assert_not_called()
    reporter.shutdown()


def test_settings_fall_back_on_bad_values(monkeypatch):
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_TIMEOUT", "abc")
    monkeypatch.setenv("CHRONOS_RUN_EVENTS_RETRY_AFTER", "-5")
    assert run_reporter.run_events_timeout_seconds() == 5.0
    assert run_reporter.run_events_retry_after_seconds() == 600.0


def test_default_post_targets_the_run_events_path(hub_client):
    with patch("gluesync_scheduler.core.play_pause.CoreHubClient.post_run_event", return_value=answered(202)) as post:
        run_reporter._post_to_core_hub(body(), 3.0)
    post.assert_called_once_with("/api/modules/chronos/run-events", body(), 3.0)


# ---------------------------------------------------------------------------
# Bodies
# ---------------------------------------------------------------------------

def test_started_body_has_the_contract_shape():
    ctx = schedule_ctx(group_ids=("g1",), entity_ids=())
    out = run_events.build_event("started", ctx, occurred_at=datetime(2026, 12, 12, 17, 0, tzinfo=UTC))
    assert out == {
        "event": "started",
        "run": {"runId": "run-1", "kind": "schedule", "scheduleId": "5", "name": "nightly", "trigger": "schedule",
                "taskType": "pipeline_stop", "target": {"pipelineId": "p1", "groupIds": ["g1"], "entityIds": []}},
        "occurredAt": "2026-12-12T17:00:00.000Z",
    }


def test_event_run_body_uses_the_trigger_name_and_omits_absent_keys():
    ctx = RunContext(run_id="r", kind="event", trigger="platform_event", trigger_id="12", trigger_name=JAPANESE,
                     task_type="entity_start", caused_by_event_id="ce-1")
    out = run_events.build_event("completed", ctx, {"outcome": "success", "durationMs": 10, "error": None})
    assert out["run"]["name"] == JAPANESE
    assert "scheduleId" not in out["run"]
    assert "pipelineId" not in out["run"]["target"]
    assert "error" not in out
    assert out["causedByEventId"] == "ce-1"


def test_failed_run_reports_core_hub_status_and_may_still_apply(recorder):
    run_events.report_finished(schedule_ctx(), False, 1200,
                               "Core Hub did not answer POST /x within 300 s (timed out); the command may still be applied by Core Hub",
                               "Core Hub answered 504: timeout", 504)
    out = recorder.bodies[0]
    assert out["event"] == "failed"
    assert out["outcome"] == "failure"
    assert out["durationMs"] == 1200
    assert out["mayStillApply"] is True
    assert out["coreHubStatus"] == 504
    run_events.report_finished(schedule_ctx(), False, 5, "The command may still be applied by Core Hub")
    assert recorder.bodies[-1]["mayStillApply"] is False  # from the stored status, not from the text
    recorder.bodies.pop()
    run_events.report_finished(schedule_ctx(), False, 5, "Core Hub answered HTTP 406: maintenance")
    assert "coreHubStatus" not in recorder.bodies[1]  # only from the structured status, never parsed from text
    assert recorder.bodies[1]["mayStillApply"] is False
    assert "coreHubReason" not in recorder.bodies[1]
    run_events.report_finished(schedule_ctx(), True, 7)
    assert recorder.bodies[2]["event"] == "completed"
    assert "error" not in recorder.bodies[2]


def test_trigger_flow_hitting_a_504_may_still_apply(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db, name="slow hub", platform_event=None)
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow", AsyncMock(return_value=False)), \
            patch("gluesync_scheduler.core.play_pause.recent_core_hub_failure",
                  return_value=("Core Hub answered 504: timed out", 504)):
        asyncio.run(TriggerFlowService(db).fire(flow.id, source="webhook"))
    assert recorder.bodies[1]["coreHubStatus"] == 504
    assert recorder.bodies[1]["mayStillApply"] is True
    db.close()


def test_a_remembered_timeout_is_a_504_for_the_run(recorder):
    from gluesync_scheduler.core import play_pause
    import time as _time
    before = _time.time() - 1
    play_pause._remember_hub_error("https://hub/pipelines/p9/commands/sync/start", 504, "timed out")
    assert play_pause.recent_core_hub_failure("p9", before) == ("Core Hub answered 504: timed out", 504)
    assert play_pause.recent_core_hub_failure("p9", _time.time() + 5) == (None, None)
    assert play_pause.recent_core_hub_failure(None, before) == (None, None)


def test_reasons_are_short_and_redacted(recorder):
    secret_jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJjaHJvbm9zIn0.c2lnbmF0dXJl"
    message = ("Core Hub said: Authorization: Bearer abc.def-123 token=s3cr3t password: hunter2 " + secret_jwt + " "
               + "x" * 600)
    run_events.report_finished(schedule_ctx(), False, 1, message, "api_key=AKIA123 refused")
    out = recorder.bodies[0]
    assert len(out["error"]) <= 300
    assert "abc.def-123" not in out["error"]
    assert "s3cr3t" not in out["error"]
    assert "hunter2" not in out["error"]
    assert secret_jwt not in out["error"]
    assert "Bearer [redacted]" in out["error"]
    assert out["coreHubReason"] == "api_key=[redacted] refused"
    assert run_events.short_reason("password: hunter2 ok") == "password: [redacted] ok"
    assert run_events.short_reason(None) is None


@pytest.mark.parametrize("raw, expected", [
    ("password: hunter2 ok", "password: [redacted] ok"),
    ("token=abc123 and more", "token=[redacted] and more"),
    ("X-Trigger-Token: s3cr3t-value", "X-Trigger-Token: [redacted]"),
    ("Authorization: Bearer abc.def-123", "Authorization: Bearer [redacted]"),
    ("Authorization: Basic dXNlcjpwYXNz", "Authorization: Basic [redacted]"),
    ("see https://admin:pa55w0rd@hub.local/api now", "see https://[redacted]@hub.local/api now"),
    ("jdbc login scott/tiger@orcl failed", "jdbc login [redacted]@orcl failed"),
    ('{"password": "hunter2", "user": "bob"}', '{"password": "[redacted]", "user": "bob"}'),
    ("api_key=AKIA123 refused", "api_key=[redacted] refused"),
    ("monkey: banana", "monkey: banana"),
    ("passenger: Ana, keyboard=us", "passenger: Ana, keyboard=us"),
])
def test_short_reason_masks_secrets_and_nothing_else(raw, expected):
    assert run_events.short_reason(raw) == expected


def test_cancelled_trigger_run_is_reported_failed_and_reraised(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db, name="slow", platform_event=None)
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow",
               AsyncMock(side_effect=asyncio.CancelledError())):
        firing = TriggerFlowService(db).fire(flow.id, source="webhook")
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(firing)
    assert recorder.events() == ["started", "failed"]
    assert recorder.bodies[1]["mayStillApply"] is True
    assert "cancelled" in recorder.bodies[1]["error"]
    db.close()


def wait_for(condition, timeout=5.0):
    import time as _time
    deadline = _time.monotonic() + timeout
    while _time.monotonic() < deadline:
        if condition():
            return True
        _time.sleep(0.02)
    return condition()


def test_missed_body_skipped_and_caught_up(recorder):
    due = datetime(2026, 12, 12, 2, 0, tzinfo=UTC)
    now = due + timedelta(hours=3)
    run_events.report_missed(schedule_ctx(), due, None, False, now=now)
    run_events.report_missed(schedule_ctx(), due.replace(tzinfo=None), now.replace(tzinfo=None), True, now=now)
    skipped, caught = recorder.bodies
    assert skipped["ranAt"] is None
    assert skipped["catchUp"] is False
    assert skipped["lateBySeconds"] == 10800
    assert skipped["dueAt"] == "2026-12-12T02:00:00.000Z"
    assert caught["ranAt"] == "2026-12-12T05:00:00.000Z"
    assert caught["catchUp"] is True


def test_report_skipped_runs_uses_the_job_rows(recorder):
    job = SimpleNamespace(id=3, name="exit", task_type=TaskType.PIPELINE_EXIT_MAINTENANCE, pipeline_id="p", entity_ids=None, group_ids="[]")
    run = SimpleNamespace(job_id=3, fire_time=datetime(2026, 12, 1, tzinfo=UTC))
    gone = SimpleNamespace(job_id=99, fire_time=datetime(2026, 12, 1, tzinfo=UTC))
    run_events.report_skipped_runs([job], [run, gone], now=datetime(2026, 12, 2, tzinfo=UTC))
    assert len(recorder.bodies) == 1
    assert recorder.bodies[0]["run"]["taskType"] == "pipeline_exit_maintenance"


def test_report_missed_fire_reads_the_job(recorder, session_factory):
    db = session_factory()
    job = ScheduledJob(name="hourly", cron_expression="0 * * * *", task_type=TaskType.PIPELINE_START, pipeline_id="p1", enabled=True, command="run", cron_job_identifier="hourly-1")
    db.add(job)
    db.commit()
    job_id = job.id
    db.close()
    run_events.report_missed_fire(job_id, datetime(2026, 12, 12, 1, 0))
    run_events.report_missed_fire(9999, datetime(2026, 12, 12, 1, 0, tzinfo=UTC))
    assert len(recorder.bodies) == 1
    out = recorder.bodies[0]
    assert out["event"] == "missed"
    assert out["ranAt"] is None
    assert out["run"]["name"] == "hourly"


def test_id_lists_accept_json_lists_and_plain_values():
    assert run_events._id_list('["a", "b"]') == ("a", "b")
    assert run_events._id_list("not-json") == ("not-json",)
    assert run_events._id_list(["x", None, ""]) == ("x",)
    assert run_events._id_list(5) == ()
    assert run_events._id_list(None) == ()


def test_flow_context_joins_task_types_and_keeps_the_event_id():
    flow = SimpleNamespace(id=12, name=JAPANESE)
    events = [SimpleNamespace(task_type=TaskType.ENTITY_STOP, pipeline_id="p1", entity_ids='["e1"]', group_ids=None),
              SimpleNamespace(task_type=TaskType.ENTITY_START, pipeline_id="p1", entity_ids='["e1"]', group_ids=None)]
    ctx = run_events.context_for_flow(flow, "platform_event", events, {"id": "ce-9", "type": "gluesync.entity.cdc.stopped"})
    assert ctx.task_type == "entity_stop,entity_start"
    assert ctx.entity_ids == ("e1",)
    assert ctx.trigger == "platform_event"
    assert ctx.caused_by_event_id == "ce-9"
    assert ctx.kind == "event"
    webhook = run_events.context_for_flow(flow, "webhook", events, {"id": "ce-9"})
    assert webhook.trigger == "webhook"
    assert webhook.caused_by_event_id is None


def test_job_run_reuses_the_catch_up_run_id():
    job = SimpleNamespace(id=4, name="n", task_type=TaskType.PIPELINE_STOP, pipeline_id="p", entity_ids=None, group_ids=None)
    due = datetime(2026, 12, 12, 1, 0, tzinfo=UTC)
    placeholder = run_events.catch_up_placeholder(4, due)
    with run_context.use(placeholder):
        ctx = run_events.context_for_job_run(job, False)
    assert ctx.run_id == placeholder.run_id
    assert ctx.catch_up_due_at == due
    assert ctx.schedule_name == "n"
    with run_context.use(run_events.catch_up_placeholder(5, due)):
        other = run_events.context_for_job_run(job, True)
    assert other.run_id != placeholder.run_id
    assert other.trigger == "manual"


# ---------------------------------------------------------------------------
# Loop guard
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("event_type", [
    "gluesync.chronos.run.completed", "GLUESYNC.CHRONOS.RUN.FAILED", "gluesync.chronos", "CHRONOS_RUN_MISSED",
])
def test_chronos_events_are_rejected_on_create_and_update(event_type):
    event = TriggerEventCreate(task_type=TaskType.PIPELINE_STOP, pipeline_id="p1", execution_mode=ExecutionMode.SYNC)
    with pytest.raises(ValidationError, match="Chronos event"):
        TriggerFlowCreate(name="loop", platform_event=event_type, events=[event])
    with pytest.raises(ValidationError, match="Chronos event"):
        TriggerFlowUpdate(platform_event=event_type)


def test_other_platform_events_are_accepted():
    event = TriggerEventCreate(task_type=TaskType.PIPELINE_STOP, pipeline_id="p1", execution_mode=ExecutionMode.SYNC)
    assert TriggerFlowCreate(name="ok", platform_event="ENTITY_CDC_STOPPED", events=[event]).platform_event == "ENTITY_CDC_STOPPED"
    assert TriggerFlowUpdate(platform_event=None).platform_event is None


@pytest.mark.parametrize("payload, skipped", [
    ({"type": "gluesync.chronos.run.completed"}, True),
    ({"eventType": "CHRONOS_RUN_STARTED"}, True),
    ({"type": "gluesync.entity.cdc.stopped", "initiator": {"kind": "chronos", "via": {"triggerId": "12"}}}, True),
    ({"type": "gluesync.entity.cdc.stopped", "data": {"initiator": {"via": {"triggerId": 12}}}}, True),
    ({"type": "gluesync.entity.cdc.stopped", "initiator": {"kind": "chronos", "via": {"triggerId": "13"}}}, False),
    ({"type": "gluesync.entity.cdc.stopped", "initiator": "user"}, False),
    ({"type": "gluesync.entity.cdc.stopped"}, False),
    (None, False),
])
def test_platform_event_skip_reason(payload, skipped):
    assert (run_events.platform_event_skip_reason(12, payload) is not None) is skipped


# ---------------------------------------------------------------------------
# Runs end to end inside Chronos (Core Hub mocked)
# ---------------------------------------------------------------------------

def make_flow(db, name=JAPANESE, platform_event="ENTITY_CDC_STOPPED"):
    flow = TriggerFlow(name=name, enabled=True, secret_token="x", platform_event=platform_event, routing="broadcast")
    db.add(flow)
    db.commit()
    db.add(TriggerFlowEvent(trigger_flow_id=flow.id, position=0, task_type=TaskType.ENTITY_START, pipeline_id="p1",
                            entity_ids='["e1"]', execution_mode=ExecutionMode.SYNC))
    db.commit()
    return flow


def test_platform_event_fire_reports_the_run_and_runs_with_its_initiator(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db)
    seen = []

    async def fake_execute(flow_id, events, source, event_payload):
        seen.append(run_context.initiator_headers())
        return True

    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow", side_effect=fake_execute):
        ok, _ = asyncio.run(TriggerFlowService(db).fire(flow.id, source="platform_event",
                                                        event_payload={"id": "ce-7", "type": "gluesync.entity.cdc.stopped"}))
    assert ok
    assert seen[0]["X-Gluesync-Chronos-Trigger-Kind"] == "platform_event"
    assert seen[0]["X-Gluesync-Chronos-Trigger-Id"] == str(flow.id)
    assert recorder.events() == ["started", "completed"]
    assert recorder.bodies[1]["causedByEventId"] == "ce-7"
    assert recorder.bodies[0]["run"]["runId"] == recorder.bodies[1]["run"]["runId"] == seen[0]["X-Gluesync-Chronos-Run-Id"]
    db.close()


def test_chronos_event_never_fires_a_flow(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db)
    execute = AsyncMock(return_value=True)
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow", execute):
        ok, _ = asyncio.run(TriggerFlowService(db).fire(flow.id, source="platform_event",
                                                        event_payload={"type": "gluesync.chronos.run.completed"}))
        ok2, _ = asyncio.run(TriggerFlowService(db).fire(flow.id, source="platform_event", event_payload={
            "type": "gluesync.entity.cdc.started", "initiator": {"kind": "chronos", "via": {"triggerId": str(flow.id)}}}))
    assert ok
    assert ok2
    execute.assert_not_called()
    assert recorder.bodies == []
    db.close()


def test_webhook_fire_failure_and_exception_are_reported(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db, name="resume", platform_event=None)
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow", AsyncMock(return_value=False)):
        asyncio.run(TriggerFlowService(db).fire(flow.id, source="webhook"))
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow", AsyncMock(side_effect=RuntimeError("boom"))):
        ok, err = asyncio.run(TriggerFlowService(db).fire(flow.id, source="webhook"))
    assert not ok
    assert err == "boom"
    assert recorder.events() == ["started", "failed", "started", "failed"]
    assert recorder.bodies[1]["run"]["trigger"] == "webhook"
    assert "Chain stopped early" in recorder.bodies[1]["error"]
    assert recorder.bodies[3]["error"] == "boom"
    db.close()


def make_job(db, name="nightly stop"):
    job = ScheduledJob(name=name, cron_expression="0 1 * * *", task_type=TaskType.PIPELINE_STOP, pipeline_id="p1", enabled=True,
                       command="run", cron_job_identifier=f"job-{name}")
    db.add(job)
    db.commit()
    return job


def test_scheduled_job_run_is_reported_and_its_chain_carries_the_run(recorder, session_factory):
    import threading
    from gluesync_scheduler.services.job_service import JobService
    db = session_factory()
    job = make_job(db, name=JAPANESE)
    seen = []
    chain_seen = threading.Event()
    chain_ctx = []

    def fake_logic(self, job, manual=False, fired_at=None):
        seen.append(run_context.initiator_headers())
        return True, "ok", {}

    async def fake_chain(parent, chain_db):
        chain_ctx.append(run_context.current())
        chain_seen.set()
        return {"started": False, "success": True, "errors": []}

    with patch.object(JobService, "_execute_job_logic", fake_logic), \
            patch("gluesync_scheduler.services.chain_execution_service.chain_execution_service.execute_chain", side_effect=fake_chain):
        result = JobService(db).run_job(job.id)
        assert chain_seen.wait(5)
        assert wait_for(lambda: len(recorder.bodies) == 2)
    assert result["success"] is True
    assert seen[0]["X-Gluesync-Chronos-Trigger-Kind"] == "schedule"
    assert seen[0]["X-Gluesync-Chronos-Schedule-Id"] == str(job.id)
    assert recorder.events() == ["started", "completed"]
    assert recorder.bodies[0]["run"]["name"] == JAPANESE
    assert chain_ctx[0].trigger == "chain"
    assert chain_ctx[0].run_id == seen[0]["X-Gluesync-Chronos-Run-Id"]
    db.close()


def test_manual_run_failure_and_catch_up_are_reported(recorder, session_factory):
    from fastapi import HTTPException
    from gluesync_scheduler.services.job_service import JobService
    db = session_factory()
    job = make_job(db)
    with patch.object(JobService, "_execute_job_logic", return_value=(False, "Core Hub answered HTTP 406: in maintenance", {})), \
            patch("gluesync_scheduler.core.play_pause.recent_core_hub_failure", return_value=("Core Hub answered 406: in maintenance", 406)):
        JobService(db).run_job(job.id, manual=True)
    assert recorder.events() == ["started", "failed"]
    assert recorder.bodies[0]["run"]["trigger"] == "manual"
    assert recorder.bodies[1]["coreHubStatus"] == 406

    recorder.bodies.clear()
    placeholder = run_events.catch_up_placeholder(job.id, datetime.now(UTC) - timedelta(minutes=10))
    with patch.object(JobService, "_execute_job_logic", return_value=(True, "ok", {})), \
            patch("gluesync_scheduler.services.chain_execution_service.chain_execution_service.execute_chain", AsyncMock()):
        with run_context.use(placeholder):
            JobService(db).run_job(job.id)
        assert wait_for(lambda: len(recorder.bodies) == 3)
    assert recorder.events() == ["missed", "started", "completed"]
    assert {b["run"]["runId"] for b in recorder.bodies} == {placeholder.run_id}
    assert recorder.bodies[0]["catchUp"] is True
    assert recorder.bodies[0]["lateBySeconds"] >= 600

    recorder.bodies.clear()
    with patch.object(JobService, "_run_loaded_job", side_effect=HTTPException(status_code=500, detail="db gone")):
        service = JobService(db)
        with pytest.raises(HTTPException):
            service.run_job(job.id)
    assert recorder.events() == ["started", "failed"]
    assert recorder.bodies[1]["error"] == "db gone"
    db.close()


def test_chain_failure_is_the_run_outcome(recorder, session_factory):
    from gluesync_scheduler.services.job_service import JobService
    db = session_factory()
    job = make_job(db, name="with chain")
    chain = AsyncMock(return_value={"started": True, "success": False, "errors": ["event 2 timed out"]})
    with patch.object(JobService, "_execute_job_logic", return_value=(True, "ok", {})), \
            patch("gluesync_scheduler.services.chain_execution_service.chain_execution_service.execute_chain", chain):
        JobService(db).run_job(job.id)
        assert wait_for(lambda: len(recorder.bodies) == 2)
    assert recorder.events() == ["started", "failed"]
    assert "event 2 timed out" in recorder.bodies[1]["error"]
    recorder.bodies.clear()
    broken = AsyncMock(side_effect=RuntimeError("chain db gone"))
    with patch.object(JobService, "_execute_job_logic", return_value=(True, "ok", {})), \
            patch("gluesync_scheduler.services.chain_execution_service.chain_execution_service.execute_chain", broken):
        JobService(db).run_job(job.id)
        assert wait_for(lambda: len(recorder.bodies) == 2)
    assert recorder.events() == ["started", "failed"]
    assert "chain db gone" in recorder.bodies[1]["error"]
    db.close()


def test_cross_flow_ping_pong_stops_after_three_hops(recorder, session_factory, caplog):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow_a = make_flow(db, name="restart on stop", platform_event="gluesync.pipeline.stopped")
    flow_b = make_flow(db, name="stop on start", platform_event="gluesync.pipeline.started")
    fired = []

    async def fake_flow(flow_id, events, source="manual", event_payload=None):
        await asyncio.sleep(0)
        fired.append((flow_id, run_context.current().run_id))
        return True

    def event_of(run_id, event_id):
        payload = {"id": event_id, "type": "gluesync.pipeline.stopped"}
        if run_id:
            payload["initiator"] = {"kind": "chronos", "via": {"trigger": "platform_event", "runId": run_id}}
        return payload

    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow",
               side_effect=fake_flow), caplog.at_level(logging.WARNING):
        asyncio.run(TriggerFlowService(db).fire(flow_a.id, source="platform_event", event_payload=event_of(None, "e1")))
        for hop in range(2, 5):
            flow = flow_b if hop % 2 == 0 else flow_a
            previous_run = fired[-1][1]
            asyncio.run(TriggerFlowService(db).fire(flow.id, source="platform_event",
                                                    event_payload=event_of(previous_run, f"e{hop}")))
    assert len(fired) == 3  # hops 1, 2 and 3 run; hop 4 is refused, as Core Hub does at causation depth 4
    assert "hop 4" in caplog.text
    assert "hop 3" not in caplog.text
    db.close()


def test_unrelated_event_still_fires_and_unknown_runs_count_as_one_hop(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService
    db = session_factory()
    flow = make_flow(db, name="on stop", platform_event="gluesync.pipeline.stopped")
    with patch("gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow",
               AsyncMock(return_value=True)) as execute:
        asyncio.run(TriggerFlowService(db).fire(flow.id, source="platform_event",
                                                event_payload={"id": "x1", "type": "gluesync.pipeline.stopped"}))
    execute.assert_awaited_once()
    assert run_events.causation_depth({"initiator": {"via": {"runId": "never-seen"}}}) == 1
    assert run_events.causation_depth(None) == 1
    assert run_events.causation_depth({"id": "x2", "type": "gluesync.pipeline.stopped"}) == 1
    run_events.remember_run_depth("old", 3, now=0.0)
    assert run_events.causation_depth({"initiator": {"via": {"runId": "old"}}}, now=4000.0) == 1
    db.close()


@pytest.mark.parametrize("result, accepted", [
    ({"outcome": "answered", "status_code": 202, "message": ""}, True),
    ({"outcome": "answered", "status_code": 200, "message": "", "recognised": True}, True),
    ({"outcome": "answered", "status_code": 200, "message": "<html>", "recognised": False}, False),
])
def test_two_hundred_without_a_run_events_reply_is_an_older_hub(enabled, result, accepted):
    reporter = RunEventReporter(post=lambda b, t: result)
    reporter.report(body())
    reporter.flush()
    assert reporter.backing_off() == (not accepted)
    reporter.shutdown()


def test_run_event_reply_detection(hub_client):
    from gluesync_scheduler.core.play_pause import CoreHubClient
    html = SimpleNamespace(status_code=200, text="<html></html>", headers={"Content-Type": "text/html"}, json=lambda: None)
    reply = SimpleNamespace(status_code=200, text="{}", headers={"Content-Type": "application/json"},
                            json=lambda: {"duplicate": True})
    with patch.object(CoreHubClient, "_get_current_corehub_url", return_value="https://hub"), \
            patch.object(CoreHubClient, "_peek_token", return_value="tok"), \
            patch.object(CoreHubClient, "_do_request", side_effect=[html, reply]):
        first = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
        second = hub_client.post_run_event(run_reporter.RUN_EVENTS_PATH, {}, 3.0)
    assert first["recognised"] is False
    assert second["recognised"] is True


def test_chronos_event_check_lives_in_core_and_models_do_not_import_services():
    assert run_context.is_chronos_platform_event("gluesync.chronos.run.failed")
    assert run_context.is_chronos_platform_event("CHRONOS_RUN_STARTED")
    assert not run_context.is_chronos_platform_event("gluesync.entity.cdc.stopped")
    import gluesync_scheduler.models.trigger_schemas as schemas
    assert schemas.is_chronos_platform_event is run_context.is_chronos_platform_event


def test_loop_guard_skip_is_a_distinct_result_with_a_log_row(recorder, session_factory):
    from gluesync_scheduler.services.trigger_flow_service import FireSkipped, TriggerFlowService
    db = session_factory()
    flow = make_flow(db, name="never", platform_event="gluesync.pipeline.stopped")
    ok, reason = asyncio.run(TriggerFlowService(db).fire(
        flow.id, source="platform_event", event_payload={"type": "gluesync.chronos.run.failed"}))
    assert ok is True
    assert isinstance(reason, FireSkipped)
    assert "Chronos event" in reason
    logs = TriggerFlowService(db).get_execution_logs(flow.id)
    assert [(row.status, row.source) for row in logs] == [("skipped", "platform_event")]
    assert logs[0].error_message == str(reason)
    assert recorder.bodies == []
    db.close()


def test_wait_true_answers_skipped_not_completed(session_factory):
    import json as _json
    from gluesync_scheduler.api import trigger_router
    from gluesync_scheduler.services.trigger_flow_service import FireSkipped
    svc = MagicMock()
    svc.fire = AsyncMock(return_value=(True, FireSkipped("hop 4")))
    flow = SimpleNamespace(name="loop")
    response = asyncio.run(trigger_router._execute_trigger_flow(
        svc=svc, flow=flow, flow_id=1, source="platform_event", event_payload={}, events_count=1,
        wait=True, wait_timeout_seconds=5))
    payload = _json.loads(response.body)
    assert payload["status"] == "skipped"
    assert "hop 4" in payload["message"]


def test_async_chain_failures_count_toward_the_outcome():
    from gluesync_scheduler.services.chain_execution_service import ChainExecutionService
    service = ChainExecutionService()

    async def failing():
        return False

    async def raising():
        raise RuntimeError("cdc start refused")

    async def fine():
        return True

    async def run():
        pending = [asyncio.ensure_future(c()) for c in (failing, raising, fine)]
        return await service._finish_async(pending)

    failures = asyncio.run(run())
    assert len(failures) == 2
    assert any("cdc start refused" in f for f in failures)
    assert asyncio.run(service._finish_async([])) == []


def test_async_action_failure_fails_the_flow_and_the_chain():
    from gluesync_scheduler.services.chain_execution_service import ChainExecutionService
    service = ChainExecutionService()
    snapshot = SimpleNamespace(position=0, task_type="snapshot", execution_mode=ExecutionMode.SYNC, pipeline_id="p1")
    cdc = SimpleNamespace(position=1, task_type="cdc", execution_mode=ExecutionMode.ASYNC, pipeline_id="p1")

    async def outcomes(event):
        return event.execution_mode == ExecutionMode.SYNC

    with patch.object(service, "_execute_event", side_effect=outcomes):
        assert asyncio.run(service._run_executable_list([snapshot, cdc])) is False
    with patch.object(service, "_execute_event", AsyncMock(return_value=True)):
        assert asyncio.run(service._run_executable_list([snapshot, cdc])) is True

    job = SimpleNamespace(task_type="snapshot")
    errors = []

    async def failed_step(*_args):
        return False

    with patch.object(service, "_measured_async_step", side_effect=failed_step):
        asyncio.run(service._run_chained_events(job, [cdc], None, errors))
    assert errors == ["An async event failed or timed out"]


@pytest.mark.parametrize("parent_depth, skipped", [(None, False), (1, False), (2, False), (3, True)])
def test_depth_numbering_matches_core_hub(parent_depth, skipped):
    payload = {"type": "gluesync.pipeline.stopped"}
    if parent_depth is not None:
        run_events.remember_run_depth(f"parent-{parent_depth}", parent_depth)
        payload["initiator"] = {"kind": "chronos", "via": {"runId": f"parent-{parent_depth}"}}
    expected_depth = 1 if parent_depth is None else parent_depth + 1
    assert run_events.causation_depth(payload) == expected_depth
    assert (run_events.causation_depth_skip_reason(payload) is not None) is skipped
