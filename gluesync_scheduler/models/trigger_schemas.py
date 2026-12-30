#!/usr/bin/env python3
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
 * Copyright (C) 2025 MOLO17. All rights reserved.
"""

import json
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator, validator

from gluesync_scheduler.models.models import WITH_SNAPSHOT_DESCRIPTION, TaskType
from gluesync_scheduler.core.run_context import is_chronos_platform_event
from gluesync_scheduler.models.schemas import (
    AuditPurgeFieldsMixin,
    AuditPurgeValidatorMixin,
    AiAgentRunFieldsMixin,
    AiAgentRunValidatorMixin,
    EntityValidationFieldsMixin,
    EntityValidationValidatorMixin,
    QueryStudioFieldsMixin,
    QueryStudioValidatorMixin,
    VisualizeRefreshFieldsMixin,
    VisualizeRefreshValidatorMixin,
)
from gluesync_scheduler.core.timezone_utils import as_utc, get_env_timezone, get_zone
from gluesync_scheduler.services.origin_routing import (
    ROUTING_BROADCAST,
    ROUTING_ORIGIN,
    default_routing_for_platform_event,
    normalize_routing,
)


# ---------------------------------------------------------------------------
# Shared sub-schemas
# ---------------------------------------------------------------------------

def _in_scheduler_timezone(dt: Optional[datetime]) -> Optional[str]:
    """ISO 8601 with its offset, in the scheduler's TIMEZONE. SQLite returns naive values,
    which are UTC; sent without an offset, the UI would read them as local time (GS-1495)."""
    if dt is None:
        return None
    dt = as_utc(dt)
    try:
        dt = dt.astimezone(get_zone(get_env_timezone("UTC")))
    except Exception:
        pass
    return dt.isoformat()


class TriggerEventMode(str, Enum):
    ASYNC = "async"
    SYNC = "sync"


class TriggerRouting(str, Enum):
    """How a platform-event trigger selects which action to run."""
    ORIGIN = ROUTING_ORIGIN
    BROADCAST = ROUTING_BROADCAST


class TriggerEventBase(
    QueryStudioFieldsMixin,
    QueryStudioValidatorMixin,
    AiAgentRunFieldsMixin,
    AiAgentRunValidatorMixin,
    EntityValidationFieldsMixin,
    EntityValidationValidatorMixin,
    VisualizeRefreshFieldsMixin,
    VisualizeRefreshValidatorMixin,
    AuditPurgeFieldsMixin,
    AuditPurgeValidatorMixin,
    BaseModel,
):
    task_type: TaskType = Field(..., description="Type of task to perform")
    pipeline_id: str = Field("", description="Pipeline ID to operate on. Optional for ai_agent_run, brain_reindex, visualize_refresh, and corehub_backup.")
    entity_ids: Optional[List[str]] = Field(None, description="Entity IDs (required for entity operations)")
    group_ids: Optional[List[str]] = Field(None, description="Group IDs (required for group operations)")
    with_snapshot: bool = Field(False, description=WITH_SNAPSHOT_DESCRIPTION)
    snapshot_write_method: str = Field(
        "UPSERT",
        description="Snapshot write method: UPSERT or INSERT",
        pattern="^(UPSERT|INSERT)$",
    )
    execution_mode: TriggerEventMode = Field(
        TriggerEventMode.ASYNC,
        description="async: fire-and-forget; sync: wait for this event's answer before the next one, and stop when it failed",
    )

class TriggerEventCreate(TriggerEventBase):
    """Schema used when creating trigger events (no extra fields)."""
    pass


class TriggerEventResponse(TriggerEventBase):
    """Schema returned by the API for a trigger event."""
    id: int
    position: int
    trigger_flow_id: int

    @validator("entity_ids", "group_ids", pre=True)
    def parse_json_id_list(cls, v):
        if isinstance(v, str):
            try:
                return json.loads(v)
            except json.JSONDecodeError:
                return None
        return v

    model_config = ConfigDict(from_attributes=True)


# ---------------------------------------------------------------------------
# TriggerFlow schemas
# ---------------------------------------------------------------------------

def _reject_chronos_platform_event(value: Optional[str]) -> Optional[str]:
    """Loop guard (GS-1495): a Chronos run event cannot fire a trigger flow."""
    if value and is_chronos_platform_event(value):
        raise ValueError(
            f"platform_event '{value}' is a Chronos event (gluesync.chronos.*) and cannot fire a trigger flow"
        )
    return value


class TriggerFlowBase(BaseModel):
    name: str = Field(..., description="Human-readable name for this trigger flow", example="post-deploy-resync")
    description: Optional[str] = Field(None, description="Optional description", example="Fired after each production deploy")
    enabled: bool = Field(True, description="Whether this trigger flow is active")


class TriggerFlowCreate(TriggerFlowBase):
    platform_event: Optional[str] = Field(None, description="Platform event type that triggers this flow (e.g. ENTITY_CDC_STARTED). If set, a webhook is registered in CoreHub to listen for this event.")
    routing: Optional[TriggerRouting] = Field(
        None,
        description="origin: Route to the source. broadcast: Broadcast to every action on this flow. Omitted uses origin for entity-scoped platform events (table reorg, truncate, table DDL) and broadcast otherwise.",
    )
    events: List[TriggerEventCreate] = Field(
        ...,
        min_length=1,
        description="Ordered list of actions to execute when this flow is fired",
    )

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "name": "post-deploy-resync",
                "description": "Triggered after each production deploy",
                "enabled": True,
                "events": [
                    {
                        "task_type": "pipeline_stop",
                        "pipeline_id": "prod-pipeline",
                        "execution_mode": "sync",
                    },
                    {
                        "task_type": "pipeline_snapshot",
                        "pipeline_id": "prod-pipeline",
                        "with_snapshot": True,
                        "snapshot_write_method": "UPSERT",
                        "execution_mode": "sync",
                    },
                    {
                        "task_type": "pipeline_start",
                        "pipeline_id": "prod-pipeline",
                        "execution_mode": "async",
                    },
                ],
            }
        }
    )


    @field_validator("platform_event")
    @classmethod
    def platform_event_not_chronos(cls, v):
        return _reject_chronos_platform_event(v)

    @validator("routing", always=True)
    def default_routing(cls, v, values):
        if v is not None:
            return TriggerRouting(normalize_routing(v.value if hasattr(v, "value") else v))
        return TriggerRouting(default_routing_for_platform_event(values.get("platform_event")))


class TriggerFlowUpdate(BaseModel):
    """All fields optional — only provided fields are updated."""
    name: Optional[str] = Field(None, description="Updated name")
    description: Optional[str] = Field(None, description="Updated description")
    enabled: Optional[bool] = Field(None, description="Enable or disable the flow")
    platform_event: Optional[str] = Field(None, description="Platform event type that triggers this flow")
    routing: Optional[TriggerRouting] = Field(
        None,
        description="origin: Route to the source. broadcast: Broadcast.",
    )
    events: Optional[List[TriggerEventCreate]] = Field(
        None,
        description="Replace all events with this list (pass empty list to clear — at least 1 required on create)",
    )

    @field_validator("platform_event")
    @classmethod
    def platform_event_not_chronos(cls, v):
        return _reject_chronos_platform_event(v)


class TriggerFlowResponse(TriggerFlowBase):
    """Full TriggerFlow returned by the API."""
    id: int
    platform_event: Optional[str] = None
    routing: Optional[str] = Field(
        None,
        description="origin: Route to the source. broadcast: Broadcast. Null/omitted is broadcast.",
    )
    # secret_token is intentionally omitted here — only returned on create/regenerate
    trigger_url: str = Field(..., description="Stable URL to POST for firing this flow")
    events: List[TriggerEventResponse] = Field(default_factory=list)
    last_triggered: Optional[datetime] = None
    last_successful_trigger: Optional[datetime] = None
    last_error_message: Optional[str] = None
    last_trigger_error_time: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime

    @field_serializer(
        "last_triggered", "last_successful_trigger",
        "last_trigger_error_time", "created_at", "updated_at",
    )
    def serialize_dt(self, dt: Optional[datetime], info) -> Optional[str]:
        return _in_scheduler_timezone(dt)

    model_config = ConfigDict(from_attributes=True)


class TriggerFlowCreateResponse(TriggerFlowResponse):
    """Returned only on creation and token regeneration — includes the plaintext secret."""
    secret_token: str = Field(..., description="Secret token (shown once — store it safely)")


class TriggerFlowList(BaseModel):
    items: List[TriggerFlowResponse]
    total: int


# ---------------------------------------------------------------------------
# Fire endpoint schemas
# ---------------------------------------------------------------------------

class FireStatus(str, Enum):
    QUEUED = "queued"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class FireResponse(BaseModel):
    trigger_flow_id: int
    triggered_at: str
    status: FireStatus
    events_count: int
    message: str
    detail: Optional[Dict[str, Any]] = None


# ---------------------------------------------------------------------------
# Execution log schemas
# ---------------------------------------------------------------------------

class ExecutionLogResponse(BaseModel):
    id: int
    trigger_flow_id: int
    status: str
    source: Optional[str] = None
    error_message: Optional[str] = None
    duration_ms: Optional[int] = None
    triggered_at: datetime

    @field_serializer("triggered_at")
    def serialize_triggered_at(self, dt: datetime, info) -> Optional[str]:
        return _in_scheduler_timezone(dt)

    model_config = ConfigDict(from_attributes=True)
