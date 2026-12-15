#!/usr/bin/env python3
"""GS-1557: origin routing against the real Core Hub webhook body (CloudEvents envelope).

Core Hub (2.3.x) sends `source: "gluesync"` (the producer URI) and publishes the originating
object as `eventSource` {kind, id} and `data.source`. These tests pin that shape.
"""

import asyncio
import json
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from gluesync_scheduler.db.database import Base
from gluesync_scheduler.models.models import ExecutionMode, TaskType, TriggerFlow, TriggerFlowEvent
from gluesync_scheduler.services.origin_routing import (
    EventSource,
    ROUTING_ORIGIN,
    extract_event_source,
    filter_events_for_routing,
)
from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService

PIPELINE_ID = "56a881c0"
ENTITY_ID = "80391a53"
TRIGGER = "gluesync_scheduler.services.trigger_flow_service.chain_execution_service.execute_trigger_flow"


def hub_body(**overrides):
    """ENTITY_CDC_STOPPED body as Core Hub 2.3.3.0 builds it (WebhookPayload.kt)."""
    body = {
        "specversion": "1.0",
        "id": "3f6c0e0e-0000-4000-8000-000000000001",
        "source": "gluesync",
        "type": "gluesync.entity.cdc.stopped",
        "time": "2026-12-15T06:50:27Z",
        "datacontenttype": "application/json",
        "severity": "INFO",
        "pipelineId": PIPELINE_ID,
        "pipelineName": "testpp",
        "entityId": ENTITY_ID,
        "entityName": "public.customers",
        "message": "CDC task stopped",
        "eventSource": {"kind": "entity", "id": ENTITY_ID},
        "data": {"source": {"kind": "entity", "id": ENTITY_ID}},
    }
    body.update(overrides)
    return {key: value for key, value in body.items() if value is not None}


def _action(entity_ids):
    return SimpleNamespace(entity_ids=json.dumps(entity_ids), group_ids=None, pipeline_id=PIPELINE_ID)


@pytest.fixture
def db_session():
    engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False})
    Base.metadata.create_all(bind=engine)
    db = sessionmaker(autocommit=False, autoflush=False, bind=engine)()
    try:
        yield db
    finally:
        db.close()
        Base.metadata.drop_all(bind=engine)


class TestHubEnvelopeSource:
    def test_real_envelope_uses_event_source(self):
        assert extract_event_source(hub_body()) == EventSource(kind="entity", id=ENTITY_ID)

    def test_producer_uri_is_not_the_origin(self):
        assert extract_event_source(hub_body()).id != "gluesync"

    def test_data_source_only(self):
        body = hub_body(eventSource=None)
        assert extract_event_source(body) == EventSource(kind="entity", id=ENTITY_ID)

    def test_event_source_beats_data_source(self):
        body = hub_body(data={"source": {"kind": "entity", "id": "from-data"}})
        assert extract_event_source(body) == EventSource(kind="entity", id=ENTITY_ID)

    @pytest.mark.parametrize(
        "ids, expected",
        [
            ({"entityId": "e-1", "groupId": "g-1", "pipelineId": "p-1"}, EventSource("entity", "e-1")),
            ({"entityId": None, "groupId": "g-1", "pipelineId": "p-1"}, EventSource("group", "g-1")),
            ({"entityId": None, "groupId": None, "agentId": "a-1", "pipelineId": "p-1"}, EventSource("agent", "a-1")),
            ({"entityId": None, "groupId": None, "pipelineId": "p-1"}, EventSource("pipeline", "p-1")),
        ],
    )
    def test_ids_only_follow_the_hub_resolve_order(self, ids, expected):
        body = hub_body(eventSource=None, data=None, **ids)
        assert extract_event_source(body) == expected

    def test_envelope_event_uuid_and_type_are_never_the_origin(self):
        body = hub_body(eventSource=None, data=None, entityId=None, pipelineId=None)
        assert extract_event_source(body) is None

    def test_system_event_source_is_kept(self):
        body = hub_body(eventSource={"kind": "system", "id": "gluesync"}, entityId=None, pipelineId=None)
        assert extract_event_source(body) == EventSource(kind="system", id="gluesync")


class TestLegacyShapes:
    def test_source_object_still_works(self):
        assert extract_event_source({"source": {"kind": "table", "id": "t-9"}}) == EventSource("table", "t-9")

    def test_nested_event_source_object_still_works(self):
        assert extract_event_source({"event": {"source": {"kind": "group", "id": "g-1"}}}) == EventSource("group", "g-1")

    def test_bare_source_string_without_envelope_still_works(self):
        assert extract_event_source({"source": "t-1"}) == EventSource(kind=None, id="t-1")

    def test_entity_id_without_envelope_still_works(self):
        assert extract_event_source({"entityId": "e-1"}) == EventSource("entity", "e-1")

    def test_generic_id_without_envelope_still_works(self):
        assert extract_event_source({"data": {"objectId": "obj-2"}}) == EventSource("object", "obj-2")


class TestRoutingWithHubBody:
    def test_action_for_the_stopped_entity_matches(self):
        actions = [_action([ENTITY_ID])]
        assert filter_events_for_routing(actions, ROUTING_ORIGIN, hub_body(), flow_id=1) == actions

    def test_action_for_another_entity_does_not_match(self):
        actions = [_action(["other-entity"])]
        assert filter_events_for_routing(actions, ROUTING_ORIGIN, hub_body(), flow_id=1) == []

    def test_system_event_matches_no_action(self):
        body = hub_body(eventSource={"kind": "system", "id": "gluesync"}, entityId=None, pipelineId=None, data=None)
        assert filter_events_for_routing([_action([ENTITY_ID])], ROUTING_ORIGIN, body, flow_id=1) == []


class TestFireWithHubBody:
    def _seed_flow(self, db, entity_ids):
        flow = TriggerFlow(
            name="Source Routing",
            enabled=True,
            platform_event="ENTITY_CDC_STOPPED",
            routing=ROUTING_ORIGIN,
            secret_token="tok",
        )
        db.add(flow)
        db.flush()
        for position, entity_id in enumerate(entity_ids):
            db.add(
                TriggerFlowEvent(
                    trigger_flow_id=flow.id,
                    position=position,
                    task_type=TaskType.ENTITY_VALIDATE,
                    pipeline_id=PIPELINE_ID,
                    entity_ids=json.dumps([entity_id]),
                    execution_mode=ExecutionMode.ASYNC,
                )
            )
        db.commit()
        return flow.id

    def _fire(self, db, flow_id, body):
        with patch(TRIGGER, new=AsyncMock(return_value=True)) as execute:
            ok, _ = asyncio.run(TriggerFlowService(db).fire(flow_id, source="platform_event", event_payload=body))
        return ok, execute

    def test_origin_flow_runs_its_action_once(self, db_session):
        flow_id = self._seed_flow(db_session, [ENTITY_ID])
        _, execute = self._fire(db_session, flow_id, hub_body())
        assert execute.await_count == 1

    def test_origin_flow_runs_only_the_matching_action(self, db_session):
        flow_id = self._seed_flow(db_session, [ENTITY_ID, "other-entity"])
        _, execute = self._fire(db_session, flow_id, hub_body())
        assert [json.loads(ev.entity_ids) for ev in execute.await_args.args[1]] == [[ENTITY_ID]]

    def test_origin_flow_for_another_entity_is_a_noop(self, db_session):
        flow_id = self._seed_flow(db_session, ["other-entity"])
        _, execute = self._fire(db_session, flow_id, hub_body())
        execute.assert_not_awaited()

    def test_noop_is_reported_as_success(self, db_session):
        flow_id = self._seed_flow(db_session, ["other-entity"])
        ok, _ = self._fire(db_session, flow_id, hub_body())
        assert ok is True
