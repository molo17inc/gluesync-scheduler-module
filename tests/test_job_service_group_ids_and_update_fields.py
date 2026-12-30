"""What a job update stores for its JSON fields, and which stored group_ids count as none."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from gluesync_scheduler.models.models import TaskType
from gluesync_scheduler.services.job_service import JobService


@pytest.mark.parametrize("field", ["entity_ids", "group_ids", "agent_input", "payload_allow_list", "visualize_parameters"])
@pytest.mark.parametrize("value, stored", [(["a", "b"], '["a", "b"]'), ({"k": 1}, '{"k": 1}'), ([], None), ({}, None), (None, None)])
def test_update_stores_json_fields_encoded_and_empty_ones_as_null(field, value, stored):
    update = {field: value}
    JobService(MagicMock())._normalize_update_json_fields(update)
    assert update == {field: stored}


def test_update_leaves_absent_fields_absent():
    update = {"name": "nightly"}
    JobService(MagicMock())._normalize_update_json_fields(update)
    assert update == {"name": "nightly"}


def _run_group_job(monkeypatch, group_ids):
    job = SimpleNamespace(
        id=1, name="group", task_type=TaskType.GROUP_START, pipeline_id="p1", entity_ids=None,
        group_ids=group_ids, with_snapshot=False, missed_run_at=None,
        enabled=True, next_run=None,
    )
    db = MagicMock()
    db.query.return_value.filter.return_value.first.return_value = job
    service = JobService(db)
    execute = MagicMock(return_value=(False, "stopped here by the test", {}))
    monkeypatch.setattr(service, "_execute_job_logic", execute)
    return service.run_job(1), execute


@pytest.mark.parametrize("group_ids", [None, "", "null", "[]"])
def test_group_job_without_group_ids_is_not_executed(monkeypatch, group_ids):
    result, execute = _run_group_job(monkeypatch, group_ids)
    assert result["success"] is False
    assert "has no group_ids" in result["message"]
    execute.assert_not_called()


def test_group_job_with_group_ids_is_executed(monkeypatch):
    _, execute = _run_group_job(monkeypatch, '["g1"]')
    execute.assert_called_once()
