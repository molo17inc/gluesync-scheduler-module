#!/usr/bin/env python3
"""Tests for Chronos entity_validate scheduling and CoreHub Validator dispatch."""

import os
import sys
from unittest.mock import patch

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.db.database import Base
from gluesync_scheduler.models.entity_validation import (
    describe_count_difference,
    describe_differences,
    entity_validation_http_payload,
    has_row_counts,
    require_entity_validation_fields,
    row_count_difference,
    saved_settings_run_fields,
    total_differences,
    validation_http_timeout_seconds,
)
from gluesync_scheduler.models.models import ChainedJobEvent, ScheduledJob, TaskType
from gluesync_scheduler.models.schemas import ChainedEventCreate, JobCreate, JobUpdate
from gluesync_scheduler.models.trigger_schemas import TriggerEventCreate
from gluesync_scheduler.services.chain_execution_service import (
    ExecutableEvent,
    ExecutionMode,
    _event_payload,
    _task_type_to_action,
    _task_type_to_webhook_events,
)
from gluesync_scheduler.services.job_service import JobService
from gluesync_scheduler.services.job_service import _task_type_to_action as job_action
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker


TEST_DB_URL = "sqlite:///:memory:"


@pytest.fixture
def db_session():
    engine = create_engine(TEST_DB_URL, connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    db = TestingSessionLocal()
    try:
        yield db
    finally:
        db.close()
        Base.metadata.drop_all(bind=engine)


def _job_create(**overrides):
    data = dict(
        name="validate-job",
        task_type=TaskType.ENTITY_VALIDATE,
        cron_expression="0 7 * * *",
        pipeline_id="pipe-1",
        entity_ids=["ent-1"],
        validation_reconcile=True,
        enabled=True,
        is_cron_expression=True,
    )
    data.update(overrides)
    return JobCreate(**data)


def _run(status, **counts):
    run = {
        "jobId": "job-1",
        "status": status,
        "sourceRowsScanned": 10,
        "targetRowsScanned": 10,
        "missingInSourceCount": 0,
        "missingInTargetCount": 0,
        "rowMismatchesCount": 0,
        "schemaDifferencesCount": 0,
    }
    run.update(counts)
    return run


# ---------------------------------------------------------------------------
# Schema / persistence
# ---------------------------------------------------------------------------

def test_create_entity_validate_job_persists_reconcile_flag(db_session):
    with patch("gluesync_scheduler.services.job_service.scheduler_service") as mock_svc:
        mock_svc.create_job.return_value = "sched-id-validate"
        mock_svc.next_fire_time.return_value = None
        svc = JobService(db_session)
        created = svc.create_job(_job_create())

    assert created.task_type == TaskType.ENTITY_VALIDATE
    assert created.validation_reconcile is True
    stored = db_session.query(ScheduledJob).filter_by(id=created.id).first()
    assert stored.validation_reconcile is True
    assert stored.entity_ids == '["ent-1"]'


def test_update_entity_validate_job_toggles_reconcile(db_session):
    with patch("gluesync_scheduler.services.job_service.scheduler_service") as mock_svc:
        mock_svc.create_job.return_value = "sched-id-validate"
        mock_svc.next_fire_time.return_value = None
        svc = JobService(db_session)
        created = svc.create_job(_job_create())
        updated = svc.update_job(created.id, JobUpdate(validation_reconcile=False))

    assert updated.validation_reconcile is False


def test_entity_validate_requires_entity_ids():
    with pytest.raises(ValidationError):
        _job_create(entity_ids=None)
    with pytest.raises(ValueError):
        require_entity_validation_fields(TaskType.ENTITY_VALIDATE, "[]")
    require_entity_validation_fields(TaskType.ENTITY_SNAPSHOT, None)


def test_reconcile_flag_defaults_false_and_coerces():
    job = _job_create(validation_reconcile=None)
    assert job.validation_reconcile is False
    event = ChainedEventCreate(
        task_type=TaskType.ENTITY_VALIDATE,
        pipeline_id="pipe-1",
        entity_ids=["ent-1"],
        validation_reconcile=1,
    )
    assert event.validation_reconcile is True
    trigger = TriggerEventCreate(task_type=TaskType.ENTITY_VALIDATE, pipeline_id="pipe-1", entity_ids=["ent-1"])
    assert trigger.validation_reconcile is False


def test_validation_mode_defaults_to_full_and_coerces():
    assert _job_create().validation_mode == "full"
    assert _job_create(validation_mode=None).validation_mode == "full"
    assert _job_create(validation_mode=" Saved_Settings ").validation_mode == "saved_settings"
    event = ChainedEventCreate(task_type=TaskType.ENTITY_SNAPSHOT, pipeline_id="pipe-1", entity_ids=["ent-1"])
    assert event.validation_mode == "full"
    trigger = TriggerEventCreate(
        task_type=TaskType.ENTITY_VALIDATE, pipeline_id="pipe-1", entity_ids=["ent-1"], validation_mode="count_only",
    )
    assert trigger.validation_mode == "count_only"
    assert JobUpdate().validation_mode is None


def test_validation_mode_rejects_unknown_values_and_count_only_with_reconcile():
    with pytest.raises(ValidationError):
        _job_create(validation_mode="rows")
    with pytest.raises(ValidationError):
        JobUpdate(validation_mode="rows")
    with pytest.raises(ValidationError):
        _job_create(validation_mode="count_only", validation_reconcile=True)
    with pytest.raises(ValidationError):
        ChainedEventCreate(
            task_type=TaskType.ENTITY_VALIDATE, pipeline_id="pipe-1", entity_ids=["ent-1"],
            validation_mode="count_only", validation_reconcile=True,
        )
    # Reconcile stays allowed with saved settings: it is skipped at run time when they are count-only.
    assert _job_create(validation_mode="saved_settings", validation_reconcile=True).validation_reconcile is True


def test_create_and_update_persist_validation_mode(db_session):
    with patch("gluesync_scheduler.services.job_service.scheduler_service") as mock_svc:
        mock_svc.create_job.return_value = "sched-id-validate"
        mock_svc.next_fire_time.return_value = None
        svc = JobService(db_session)
        created = svc.create_job(_job_create(validation_mode="count_only", validation_reconcile=False))
        stored = db_session.query(ScheduledJob).filter_by(id=created.id).first()
        assert created.validation_mode == "count_only"
        assert stored.validation_mode == "count_only"

        updated = svc.update_job(created.id, JobUpdate(validation_mode="saved_settings"))
        assert updated.validation_mode == "saved_settings"
        # An explicit null (the UI on a non-Validator action) stores the default.
        updated = svc.update_job(created.id, JobUpdate(validation_mode=None))
        assert updated.validation_mode == "full"


def test_update_rejects_count_only_on_a_reconciling_job(db_session):
    with patch("gluesync_scheduler.services.job_service.scheduler_service") as mock_svc:
        mock_svc.create_job.return_value = "sched-id-validate"
        mock_svc.next_fire_time.return_value = None
        svc = JobService(db_session)
        created = svc.create_job(_job_create(validation_reconcile=True))
        with pytest.raises(HTTPException) as excinfo:
            svc.update_job(created.id, JobUpdate(validation_mode="count_only"))
        updated = svc.update_job(
            created.id, JobUpdate(validation_mode="count_only", validation_reconcile=False),
        )

    assert excinfo.value.status_code == 400
    assert "count_only" in excinfo.value.detail
    assert updated.validation_mode == "count_only"
    assert updated.validation_reconcile is False


def test_chained_event_persists_and_returns_validation_mode(db_session):
    with patch("gluesync_scheduler.services.job_service.scheduler_service") as mock_svc:
        mock_svc.create_job.return_value = "sched-id-validate"
        mock_svc.next_fire_time.return_value = None
        svc = JobService(db_session)
        created = svc.create_job(_job_create(
            task_type=TaskType.ENTITY_SNAPSHOT,
            validation_reconcile=False,
            chained_events=[ChainedEventCreate(
                task_type=TaskType.ENTITY_VALIDATE, pipeline_id="pipe-1", entity_ids=["ent-1"],
                validation_mode="count_only",
            )],
        ))

    assert created.chained_events[0].validation_mode == "count_only"
    stored = db_session.query(ChainedJobEvent).filter_by(parent_job_id=created.id).first()
    assert stored.validation_mode == "count_only"
    assert ExecutableEvent.from_chained(stored).validation_mode == "count_only"


def test_migration_adds_validation_mode_and_old_rows_read_full(tmp_path):
    from migrations.migrate_add_entity_validation_fields import add_entity_validation_fields

    engine = create_engine(f"sqlite:///{tmp_path / 'scheduler.db'}")
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE scheduled_jobs (id INTEGER PRIMARY KEY, name VARCHAR, "
            "validation_reconcile BOOLEAN NOT NULL DEFAULT 0)"
        ))
        conn.execute(text("INSERT INTO scheduled_jobs (name, validation_reconcile) VALUES ('old', 1)"))

    add_entity_validation_fields(engine)
    add_entity_validation_fields(engine)

    with engine.connect() as conn:
        rows = conn.execute(text("SELECT name, validation_reconcile, validation_mode FROM scheduled_jobs")).all()
        conn.execute(text("INSERT INTO scheduled_jobs (name) VALUES ('new')"))
        new_mode = conn.execute(text("SELECT validation_mode FROM scheduled_jobs WHERE name = 'new'")).scalar()
    engine.dispose()
    assert [tuple(row) for row in rows] == [("old", 1, "full")]
    assert new_mode == "full"


# ---------------------------------------------------------------------------
# Routing / payloads
# ---------------------------------------------------------------------------

def test_entity_validate_is_known_task_type():
    assert _task_type_to_action(TaskType.ENTITY_VALIDATE) == "validate"
    assert job_action(TaskType.ENTITY_VALIDATE) == "validate"
    assert _task_type_to_webhook_events(TaskType.ENTITY_VALIDATE) == []


def test_chain_event_payload_carries_entities_and_reconcile():
    event = ExecutableEvent(
        id=1,
        position=0,
        task_type=TaskType.ENTITY_VALIDATE,
        pipeline_id="pipe-1",
        entity_ids='["ent-1", "ent-2"]',
        group_ids=None,
        with_snapshot=False,
        snapshot_write_method="UPSERT",
        execution_mode=ExecutionMode.SYNC,
        validation_reconcile=True,
    )
    payload = _event_payload(event)
    assert payload == {"entity_ids": ["ent-1", "ent-2"], "validation_reconcile": True, "validation_mode": "full"}


def test_http_payload_from_orm_job():
    job = ScheduledJob(
        name="v",
        task_type=TaskType.ENTITY_VALIDATE,
        cron_expression="0 * * * *",
        pipeline_id="pipe-1",
        entity_ids='["ent-1"]',
        validation_reconcile=False,
        enabled=True,
        command="pending",
        cron_job_identifier="gluesync_job_v",
        snapshot_write_method="UPSERT",
    )
    assert entity_validation_http_payload(job) == {
        "entity_ids": ["ent-1"], "validation_reconcile": False, "validation_mode": "full",
    }


def test_validation_http_timeout_scales_with_entities(monkeypatch):
    monkeypatch.setenv("SCHEDULER_VALIDATION_TIMEOUT_SECONDS", "100")
    assert validation_http_timeout_seconds(1) == 130
    assert validation_http_timeout_seconds(3) == 330


def test_job_runner_entity_validate_is_not_unknown(monkeypatch):
    from gluesync_scheduler.cli.job_runner import execute_job

    posted = {}

    class _Resp:
        status_code = 200
        text = '{"success": true}'

    def fake_post(url, json=None, headers=None, verify=None, timeout=None):
        posted.update(url=url, json=json, timeout=timeout)
        return _Resp()

    monkeypatch.setattr("gluesync_scheduler.cli.job_runner.requests.post", fake_post)
    job = ScheduledJob(
        name="v",
        task_type=TaskType.ENTITY_VALIDATE,
        cron_expression="0 * * * *",
        pipeline_id="pipe-1",
        entity_ids='["ent-1"]',
        validation_reconcile=True,
        enabled=True,
        command="pending",
        cron_job_identifier="gluesync_job_v",
        snapshot_write_method="UPSERT",
    )
    assert execute_job(job) is True
    assert posted["url"].endswith("/api/pipelines/pipe-1/validate")
    assert posted["json"] == {"entity_ids": ["ent-1"], "validation_reconcile": True, "validation_mode": "full"}
    assert posted["timeout"] >= 3600


def test_job_service_surfaces_router_detail_as_error(db_session):
    class _Resp:
        status_code = 500
        text = '{"detail": "Validation of entity ent-1 found 3 difference(s)"}'

        def json(self):
            return {"detail": "Validation of entity ent-1 found 3 difference(s)"}

    svc = JobService(db_session)
    ok, message, details = svc._interpret_execute_response(_Resp())
    assert ok is False
    assert message.endswith("Validation of entity ent-1 found 3 difference(s)")
    assert details["status_code"] == 500


# ---------------------------------------------------------------------------
# CoreHub client
# ---------------------------------------------------------------------------

def _client(fetch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    client = CoreHubClient.__new__(CoreHubClient)
    client.fetch_core_hub = fetch
    return client


def test_summary_helpers():
    run = _run("COMPLETED_WITH_WARNINGS", missingInTargetCount=2, rowMismatchesCount=1)
    assert total_differences(run) == 3
    assert describe_differences(run) == "2 only in source, 0 only in target, 1 mismatching rows, 0 schema differences"


def test_execute_entity_validation_success_without_differences(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []

    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False):
        calls.append({"path": path, "method": method, "body": body})
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING", "startedAt": "now"}
        return _run("COMPLETED")

    ok, message, details = CoreHubClient.execute_entity_validation(_client(fake_fetch), "pipe-1", "ent-1", False)
    assert ok is True
    assert "match" in message
    assert calls[0] == {"path": "/data-comparison/runs", "method": "POST", "body": {"pipelineId": "pipe-1", "entityId": "ent-1"}}
    assert calls[1]["path"] == "/data-comparison/runs/job-1"
    assert details["totalDifferences"] == 0


def test_execute_entity_validation_fails_with_breakdown_when_reconcile_disabled(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []

    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False):
        calls.append({"path": path, "method": method})
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING"}
        return _run("COMPLETED_WITH_WARNINGS", missingInTargetCount=2, rowMismatchesCount=1)

    ok, message, details = CoreHubClient.execute_entity_validation(_client(fake_fetch), "pipe-1", "ent-1", False)
    assert ok is False
    assert "found 3 difference(s)" in message
    assert "2 only in source" in message
    assert "Reconciliation is disabled" in message
    assert details["rowMismatchesCount"] == 1
    assert not any(call["path"].endswith("/reconciliation") for call in calls)


def test_execute_entity_validation_reconciles_all_when_enabled(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []

    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False):
        calls.append({"path": path, "method": method, "body": body})
        if method == "POST" and path.endswith("/reconciliation"):
            return {"jobId": "job-1", "insertedCount": 2, "deletedCount": 0, "updatedCount": 1, "skippedCount": 0}
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING"}
        return _run("COMPLETED_WITH_WARNINGS", missingInTargetCount=2, rowMismatchesCount=1)

    ok, message, details = CoreHubClient.execute_entity_validation(_client(fake_fetch), "pipe-1", "ent-1", True)
    assert ok is True
    assert "Reconciled all" in message
    reconcile_call = next(call for call in calls if call["path"].endswith("/reconciliation"))
    assert reconcile_call["body"] == {"reconcileAll": True}
    assert details["reconciliation"]["insertedCount"] == 2


def test_execute_entity_validation_reports_leftovers_after_reconcile(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")

    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False):
        if method == "POST" and path.endswith("/reconciliation"):
            return {"jobId": "job-1", "insertedCount": 1, "deletedCount": 0, "updatedCount": 0, "skippedCount": 1}
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING"}
        return _run("COMPLETED_WITH_WARNINGS", missingInTargetCount=2)

    ok, message, _ = CoreHubClient.execute_entity_validation(_client(fake_fetch), "pipe-1", "ent-1", True)
    assert ok is False
    assert "1 could not be fixed" in message


def test_execute_entity_validation_polls_until_terminal(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    statuses = iter(["PENDING", "RUNNING", "FAILED"])

    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False):
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING"}
        return _run(next(statuses), errorMessage="boom")

    ok, message, details = CoreHubClient.execute_entity_validation(_client(fake_fetch), "pipe-1", "ent-1", True)
    assert ok is False
    assert "failed: boom" in message
    assert details["status"] == "FAILED"


def test_execute_entity_validation_times_out(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    monkeypatch.setenv("SCHEDULER_VALIDATION_TIMEOUT_SECONDS", "1")
    client = _client(lambda *a, **k: {"jobId": "job-1", "status": "RUNNING"})
    # Shrink the deadline below one poll so the loop exits immediately.
    monkeypatch.setattr(
        "gluesync_scheduler.models.entity_validation.validation_timeout_seconds", lambda: 0.02
    )
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", True)
    assert ok is False
    assert "did not finish in time" in message


def test_execute_entity_validation_trigger_error():
    from gluesync_scheduler.core.play_pause import CoreHubClient

    client = _client(lambda *a, **k: {"status": "error", "status_code": 400, "message": "No comparison key"})
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False)
    assert ok is False
    assert "could not be started" in message
    assert "No comparison key" in message


# ---------------------------------------------------------------------------
# Validation modes (GS-1564)
# ---------------------------------------------------------------------------

def _count_run(status, source, target, **extra):
    """A count-only summary: Core Hub never computes the difference counters for it."""
    run = _run(status, sourceRowsScanned=0, targetRowsScanned=0, countOnly=True,
               sourceRowsCount=source, targetRowsCount=target, rowCountDifference=source - target)
    run.update(extra)
    return run


def _recording_fetch(calls, run, settings=None):
    def fake_fetch(path, method="GET", body=None, params=None, timeout=None, raw=False, retry_unavailable=None):
        calls.append({"path": path, "method": method, "body": body, "params": params})
        if retry_unavailable is not None:
            calls[-1]["retry_unavailable"] = retry_unavailable
        if path == "/data-comparison/settings":
            return settings
        if method == "POST" and path.endswith("/reconciliation"):
            return {"jobId": "job-1", "insertedCount": 0, "deletedCount": 0, "updatedCount": 0, "skippedCount": 0}
        if method == "POST":
            return {"jobId": "job-1", "status": "PENDING"}
        return run
    return fake_fetch


def test_count_helpers():
    run = _count_run("COMPLETED_WITH_WARNINGS", 1000, 998)
    assert row_count_difference(run) == 2
    assert row_count_difference({"sourceRowsCount": 5, "targetRowsCount": 7}) == -2
    assert describe_count_difference(run) == "1000 source rows, 998 target rows"
    assert total_differences(run) == 0


def test_full_mode_sends_todays_body(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []
    client = _client(_recording_fetch(calls, _run("COMPLETED")))
    ok, _, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "full")
    assert ok is True
    assert calls[0]["body"] == {"pipelineId": "pipe-1", "entityId": "ent-1"}
    assert not any(call["path"] == "/data-comparison/settings" for call in calls)


def test_count_only_mode_asks_core_hub_to_count(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []
    client = _client(_recording_fetch(calls, _count_run("COMPLETED", 10, 10)))
    ok, message, details = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "count_only")
    assert ok is True
    assert calls[0]["body"] == {"pipelineId": "pipe-1", "entityId": "ent-1", "options": {"countOnly": True}}
    assert "same number of rows (10 source rows, 10 target rows)" in message
    assert details["countOnly"] is True
    assert details["rowCountDifference"] == 0


def test_count_only_run_with_different_counts_fails_with_both_counts(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []
    run = _count_run(
        "COMPLETED_WITH_WARNINGS", 1000, 998,
        errorCode="ROW_COUNT_MISMATCH", errorMessage="Source counts 1000 rows and target 998",
    )
    client = _client(_recording_fetch(calls, run))
    ok, message, details = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "count_only")
    # Every difference counter is 0: judged on total_differences this run would pass.
    assert ok is False
    assert "row count difference of 2 (1000 source rows, 998 target rows)" in message
    assert "Core Hub: Source counts 1000 rows and target 998" in message
    assert details["rowCountDifference"] == 2
    assert not any(call["path"].endswith("/reconciliation") for call in calls)


def test_count_only_run_fails_when_counts_are_not_predictable(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    run = _count_run(
        "COMPLETED_WITH_WARNINGS", 1000, 900,
        errorCode="COUNT_NOT_PREDICTABLE", errorMessage="The pipeline does not write every source row",
    )
    client = _client(_recording_fetch([], run))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "count_only")
    assert ok is False
    assert "row count difference of 100" in message
    assert "The pipeline does not write every source row" in message


def test_count_only_request_is_judged_on_counts_without_count_only_in_the_summary(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    run = _run("COMPLETED_WITH_WARNINGS", sourceRowsCount=5, targetRowsCount=4)
    client = _client(_recording_fetch([], run))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "count_only")
    assert ok is False
    assert "row count difference of 1" in message


@pytest.mark.parametrize("counts", [{}, {"sourceRowsCount": 5}, {"targetRowsCount": 5}])
def test_count_only_run_fails_when_core_hub_reports_no_row_counts(monkeypatch, counts):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    calls = []
    # No rowCountDifference and not both counts: the difference would read 0 and pass.
    run = _run("COMPLETED", countOnly=True, **counts)
    client = _client(_recording_fetch(calls, run))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "count_only")
    assert ok is False
    assert "could not be judged: Core Hub reported no row counts" in message
    assert not any(call["path"].endswith("/reconciliation") for call in calls)


def test_has_row_counts():
    assert has_row_counts({"rowCountDifference": 0}) is True
    assert has_row_counts({"sourceRowsCount": 0, "targetRowsCount": 0}) is True
    assert has_row_counts({"sourceRowsCount": 3}) is False
    assert has_row_counts(None) is False


def test_saved_settings_mode_sends_the_saved_settings(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    settings = {
        "settings": {
            "pipelineId": "pipe-1",
            "entityId": "ent-1",
            "settings": {
                "comparisonKey": ["id"],
                "columns": ["name"],
                "columnMapping": {"name": "full_name"},
                "options": {"stringMode": "TRIM"},
                "queryOptions": {"whereConditionTarget": "", "rawColumns": ["name"]},
            },
            "updatedAt": "2026-12-17T10:00:00Z",
            "updatedBy": "operator",
        },
        "defaults": {"queryOptions": {"whereConditionSource": "region = 'EU'", "whereConditionTarget": "x = 1"}},
    }
    calls = []
    client = _client(_recording_fetch(calls, _run("COMPLETED"), settings))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "saved_settings")
    assert ok is True
    assert "No saved Validator settings" not in message
    assert calls[0] == {
        "path": "/data-comparison/settings", "method": "GET", "body": None,
        "params": {"pipelineId": "pipe-1", "entityId": "ent-1"},
        # A read: safe to send again after a 502/503.
        "retry_unavailable": True,
    }
    assert calls[1]["body"] == {
        "pipelineId": "pipe-1",
        "entityId": "ent-1",
        "comparisonKey": ["id"],
        "columns": ["name"],
        "columnMapping": {"name": "full_name"},
        "options": {"stringMode": "TRIM"},
        # The null source condition is the entity's own filter; the blank target one stays none.
        "queryOptions": {"whereConditionSource": "region = 'EU'", "whereConditionTarget": ""},
        "saveSettings": False,
    }


def test_saved_settings_mode_without_saved_settings_runs_a_full_comparison(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    settings = {"defaults": {"options": {"applyMappingFunction": True}, "queryOptions": {"whereConditionSource": "a = 1"}}}
    calls = []
    client = _client(_recording_fetch(calls, _run("COMPLETED_WITH_WARNINGS", missingInTargetCount=1), settings))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "saved_settings")
    # Nothing is taken from `defaults`, so no UDF is replayed unasked; judged on total_differences as today.
    assert calls[1]["body"] == {"pipelineId": "pipe-1", "entityId": "ent-1"}
    assert ok is False
    assert message.startswith("No saved Validator settings for entity ent-1: ran a full comparison. ")
    assert "found 1 difference(s)" in message


def test_saved_count_only_settings_skip_reconcile(monkeypatch):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    monkeypatch.setenv("SCHEDULER_VALIDATION_POLL_SECONDS", "0.01")
    settings = {"settings": {"settings": {"options": {"countOnly": True}}}}
    calls = []
    client = _client(_recording_fetch(calls, _count_run("COMPLETED_WITH_WARNINGS", 3, 2), settings))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", True, "saved_settings")
    assert ok is False
    assert "row count difference of 1" in message
    assert "Reconciliation skipped" in message
    assert not any(call["path"].endswith("/reconciliation") for call in calls)


def test_saved_settings_mode_fails_when_the_settings_cannot_be_read():
    from gluesync_scheduler.core.play_pause import CoreHubClient

    calls = []
    error = {"status": "error", "status_code": 403, "message": "Permission denied"}
    client = _client(_recording_fetch(calls, None, error))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "saved_settings")
    assert ok is False
    assert "could not read its saved Validator settings: Permission denied" in message
    assert not any(call["path"] == "/data-comparison/runs" for call in calls)


@pytest.mark.parametrize("answer", [None, ["not", "a", "dict"], "<html>gateway</html>"])
def test_saved_settings_mode_uses_a_fixed_reason_when_the_answer_is_not_a_dict(answer):
    from gluesync_scheduler.core.play_pause import CoreHubClient

    calls = []
    client = _client(_recording_fetch(calls, None, answer))
    ok, message, _ = CoreHubClient.execute_entity_validation(client, "pipe-1", "ent-1", False, "saved_settings")
    assert ok is False
    assert message == (
        "Validation of entity ent-1 could not read its saved Validator settings: Core Hub gave no usable answer"
    )
    assert not any(call["path"] == "/data-comparison/runs" for call in calls)


def test_saved_settings_run_fields_without_settings():
    assert saved_settings_run_fields(None) is None
    assert saved_settings_run_fields({"defaults": {}}) is None
    assert saved_settings_run_fields({"settings": {"settings": {}}}) == {"queryOptions": {}, "saveSettings": False}
