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

from typing import List, Optional, Dict, Any, Union
from datetime import datetime, timezone, timedelta
import json
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import os
from enum import Enum
from pydantic import BaseModel, Field, validator, field_validator, field_serializer, model_validator, ConfigDict

from gluesync_scheduler.models.models import (
    WITH_SNAPSHOT_DESCRIPTION,
    ExecutionMode,
    TaskType,
    coerce_query_read_only,
    require_query_studio_fields,
)
from gluesync_scheduler.models.ai_agent_run import parse_json_list, parse_json_object, require_ai_agent_run_fields
from gluesync_scheduler.models.transactions_audit import check_older_than_days, require_audit_purge_fields
from gluesync_scheduler.models.entity_validation import (
    VALIDATION_MODE,
    VALIDATION_MODE_FULL,
    VALIDATION_RECONCILE,
    coerce_validation_mode,
    require_entity_validation_fields,
    require_validation_mode_reconcile,
)
from gluesync_scheduler.models.visualize_refresh import coerce_parameter_map, require_visualize_refresh_fields
from gluesync_scheduler.core.timezone_utils import as_utc, get_env_timezone, get_zone, next_cron_fire

_SNAPSHOT_WRITE_METHOD_PATTERN = "^(UPSERT|INSERT)$"


class QueryStudioFieldsMixin:
    """Fields shared by schedulable Query Studio actions."""

    agent_id: Optional[str] = Field(
        None,
        description="Query Studio agent ID (required when task_type is query_studio)",
    )
    query_sql: Optional[str] = Field(
        None,
        description="SQL to execute via Query Studio",
    )
    saved_query_id: Optional[str] = Field(
        None,
        description="Query Studio saved-query ID",
    )
    query_read_only: bool = Field(
        True,
        description="Whether Query Studio execution is restricted to read-only SQL",
    )


class QueryStudioValidatorMixin:
    """Shared post-init validation for Query Studio identifiers."""

    @field_validator("query_read_only", mode="before")
    @classmethod
    def _coerce_query_read_only(cls, v):
        """UI may send null for non-Query-Studio jobs; coerce to True (SELECT-only default)."""
        return coerce_query_read_only(v, True)

    @model_validator(mode="after")
    def _validate_query_studio(self):
        """Reject QUERY_STUDIO tasks that are missing agent/SQL identifiers."""
        require_query_studio_fields(self.task_type, self.agent_id, self.query_sql, self.saved_query_id)
        return self


class AiAgentRunFieldsMixin:
    """Fields shared by schedulable AI agent run actions."""

    agent_alias: Optional[str] = Field(
        None,
        description="Published AI agent alias (required when task_type is ai_agent_run)",
    )
    agent_version: Optional[int] = Field(
        None,
        description="Optional published AI agent version",
    )
    agent_input: Optional[Dict[str, Any]] = Field(
        None,
        description="Optional JSON object template interpolated into the AI run input",
    )
    prompt_template: Optional[str] = Field(
        None,
        description="Prompt template with allow-listed dotted-path tokens",
    )
    payload_allow_list: Optional[List[str]] = Field(
        None,
        description="Dotted payload paths that may be copied into the prompt",
    )
    idempotency_key: Optional[str] = Field(
        None,
        description="Optional idempotency key template for AI run creation",
    )
    allow_ai_run_loop: bool = Field(
        False,
        description="Allow an AI run action to consume an AI_RUN_* event for one hop",
    )


class AiAgentRunValidatorMixin:
    """Shared validation for published AI agent run tasks."""

    @field_validator("payload_allow_list", mode="before")
    @classmethod
    def _parse_payload_allow_list(cls, v):
        if v is None:
            return None
        return parse_json_list(v)

    @field_validator("agent_input", mode="before")
    @classmethod
    def _parse_agent_input(cls, v):
        if v is None:
            return None
        return parse_json_object(v)

    @field_validator("allow_ai_run_loop", mode="before")
    @classmethod
    def _coerce_allow_ai_run_loop(cls, v):
        if v is None:
            return None
        return bool(v)

    @model_validator(mode="after")
    def _validate_ai_agent_run(self):
        require_ai_agent_run_fields(
            self.task_type,
            getattr(self, "agent_alias", None),
            getattr(self, "prompt_template", None),
            getattr(self, "payload_allow_list", None),
            getattr(self, "agent_input", None),
            getattr(self, "idempotency_key", None),
        )
        if self.task_type == TaskType.AI_AGENT_RUN:
            object.__setattr__(self, "pipeline_id", getattr(self, "pipeline_id", None) or "")
            object.__setattr__(self, "allow_ai_run_loop", bool(getattr(self, "allow_ai_run_loop", False)))
            object.__setattr__(self, "payload_allow_list", getattr(self, "payload_allow_list", None) or [])
        elif self.task_type in (TaskType.BRAIN_REINDEX, TaskType.VISUALIZE_REFRESH, TaskType.CORE_HUB_BACKUP):
            object.__setattr__(self, "pipeline_id", getattr(self, "pipeline_id", None) or "")
        elif not (getattr(self, "pipeline_id", None) or "").strip():
            if getattr(self, "pipeline_id", None) is not None:
                raise ValueError("pipeline_id is required")
        return self


_VALIDATION_MODE_DESCRIPTION = (
    "When task_type is entity_validate: full (default) compares every row; count_only compares "
    "only the row counts and fails the job when they differ (not with validation_reconcile); "
    "saved_settings runs with the Validator settings saved for each entity, read at every run, "
    "and runs a full comparison for an entity that has none."
)


class EntityValidationFieldsMixin:
    """Fields shared by schedulable Validator (data comparison) actions."""

    validation_reconcile: bool = Field(
        False,
        description=(
            "When task_type is entity_validate: write every difference back to the target "
            "after the comparison. When false the job fails if differences are found."
        ),
    )
    validation_mode: str = Field(
        VALIDATION_MODE_FULL,
        description=_VALIDATION_MODE_DESCRIPTION,
    )


class EntityValidationValidatorMixin:
    """Shared validation for Validator tasks."""

    @field_validator("validation_reconcile", mode="before")
    @classmethod
    def _coerce_validation_reconcile(cls, v):
        """The UI sends null for non-Validator actions; treat it as "do not reconcile"."""
        return bool(v) if v is not None else False

    @field_validator("validation_mode", mode="before")
    @classmethod
    def _coerce_validation_mode(cls, v):
        """The UI sends null for non-Validator actions; treat it as a full comparison."""
        return coerce_validation_mode(v)

    @model_validator(mode="after")
    def _validate_entity_validation(self):
        require_entity_validation_fields(self.task_type, getattr(self, "entity_ids", None))
        if getattr(self, "task_type", None) == TaskType.ENTITY_VALIDATE:
            object.__setattr__(self, VALIDATION_RECONCILE, bool(getattr(self, VALIDATION_RECONCILE, False)))
            require_validation_mode_reconcile(
                self.task_type, getattr(self, VALIDATION_MODE, None), getattr(self, VALIDATION_RECONCILE, False),
            )
        return self



class AuditPurgeFieldsMixin:
    """Fields of the transactions audit purge task."""

    audit_older_than_days: Optional[int] = Field(
        None,
        description=(
            "pipeline_audit_purge: delete ledger rows recorded more than this many days ago (1 to 36500). "
            "Empty means the retentionDays of the audit configuration."
        ),
    )


class AuditPurgeValidatorMixin:
    @model_validator(mode="after")
    def _validate_audit_purge(self):
        require_audit_purge_fields(getattr(self, "task_type", None), getattr(self, "audit_older_than_days", None))
        return self


class VisualizeRefreshFieldsMixin:
    """Fields shared by schedulable Visualize refresh actions."""

    viz_id: Optional[str] = Field(
        None,
        description="Visualization id (required when task_type is visualize_refresh)",
    )
    visualize_parameters: Optional[Dict[str, str]] = Field(
        None,
        description="Optional string map posted as the Hub refresh parameters",
    )


class VisualizeRefreshValidatorMixin:
    """Shared validation for visualize.refresh tasks."""

    @field_validator("visualize_parameters", mode="before")
    @classmethod
    def _parse_visualize_parameters(cls, v):
        if v is None:
            return None
        return coerce_parameter_map(v)

    @model_validator(mode="after")
    def _validate_visualize_refresh(self):
        require_visualize_refresh_fields(getattr(self, "task_type", None), getattr(self, "viz_id", None))
        return self


class ChainedEventMode(str, Enum):
    """Execution mode for a chained event"""
    ASYNC = "async"   # fire-and-forget; don't wait for completion
    SYNC = "sync"     # wait for the preceding step before running (see execution_mode)


class ChainedEventBase(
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
    """Fields shared by create and response schemas for chained events"""
    task_type: TaskType = Field(..., description="Type of task to perform")
    pipeline_id: str = Field("", description="Pipeline ID to operate on. Optional for ai_agent_run, brain_reindex, visualize_refresh, and corehub_backup.")
    entity_ids: Optional[List[str]] = Field(None, description="Entity IDs (required for entity operations)")
    group_ids: Optional[List[str]] = Field(None, description="Group IDs (required for group operations)")
    with_snapshot: bool = Field(False, description=WITH_SNAPSHOT_DESCRIPTION)
    snapshot_write_method: str = Field("UPSERT", description="Snapshot write method: UPSERT or INSERT", pattern=_SNAPSHOT_WRITE_METHOD_PATTERN)
    execution_mode: ChainedEventMode = Field(ChainedEventMode.ASYNC, description="async: fire-and-forget; sync: after a pipeline, entity or group step, run when all its entities are done; after an exit from maintenance, run when Core Hub reports its end; an async step of another type before it is not waited for")
    webhook_timeout_seconds: int = Field(3600, description="Timeout in seconds for waiting on the preceding step in sync mode (default: 3600 = 1 hour). It covers the whole step, the snapshot of its last entity included. After a start or redo, allow at least 60 s more than its snapshot: an entity that does not run CDC, unless registered for snapshot only, is waited for that long", ge=1)


class ChainedEventCreate(ChainedEventBase):
    """Schema used when creating chained events (no extra fields)"""
    pass


class ChainedEventResponse(ChainedEventBase):
    """Schema returned by the API for a chained event"""
    id: int
    position: int
    parent_job_id: int

    model_config = ConfigDict(from_attributes=True)


class DayOfWeek(str, Enum):
    """Days of the week for scheduling"""
    MONDAY = "monday"
    TUESDAY = "tuesday"
    WEDNESDAY = "wednesday"
    THURSDAY = "thursday"
    FRIDAY = "friday"
    SATURDAY = "saturday"
    SUNDAY = "sunday"


class ScheduleConfig(BaseModel):
    """User-friendly schedule configuration"""
    days_of_week: List[DayOfWeek] = Field(
        default_factory=list,
        description="Days of the week when the job should run (empty list means every day)",
        example=["monday", "wednesday", "friday"]
    )
    hour: int = Field(
        ..., 
        description="Hour of the day (0-23)", 
        example=8,
        ge=0,
        lt=24
    )
    minute: int = Field(
        ..., 
        description="Minute of the hour (0-59)", 
        example=30,
        ge=0,
        lt=60
    )
    
    @validator("days_of_week")
    def validate_days(cls, v):
        # Empty list means every day
        if not v:
            return v
        # Ensure all days are unique
        if len(v) != len(set(v)):
            raise ValueError("Days of week must be unique")
        return v


_DAY_OR_DESCRIPTION = (
    "When both day-of-month and day-of-week are restricted, true fires when either matches "
    "(standard cron OR), false requires both to match (AND, e.g. first Saturday of the month: '0 9 1-7 * 6')"
)


class JobBase(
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
    """Base model for job data with common fields"""
    name: str = Field(..., description="Name of the scheduled job", example="Daily entity backup")
    description: Optional[str] = Field(None, description="Optional description of the job's purpose", example="Create a daily snapshot of critical entities")
    task_type: TaskType = Field(..., description="Type of task to perform (use lowercase values in API requests):\n- entity_start: Start a specific entity within a pipeline\n- entity_stop: Stop a specific entity within a pipeline\n- pipeline_start: Start all entities in a pipeline\n- pipeline_stop: Stop all entities in a pipeline\n- entity_snapshot: Create a data snapshot of a specific entity\n- pipeline_snapshot: Create a data snapshot of all entities in a pipeline\n- group_start: Start all entities within specific groups\n- group_stop: Stop all entities within specific groups\n- group_snapshot: Create a data snapshot of all entities within specific groups\n- entity_redo: Trigger redo (snapshot + CDC restart) for a specific entity\n- pipeline_redo: Trigger redo (snapshot + CDC restart) for all entities in a pipeline\n- group_redo: Trigger redo (CDC restart, after a snapshot when with_snapshot is true) for all entities within specific groups\n- pipeline_enter_maintenance: Enter maintenance mode for a pipeline\n- pipeline_exit_maintenance: Exit maintenance mode for a pipeline\n- query_studio: Execute a Query Studio SQL query against a pipeline agent\n- ai_agent_run: Execute a published AI agent with a templated prompt\n- entity_validate: Compare source and target rows of specific entities with the Validator, optionally reconciling the target (validation_reconcile); validation_mode picks a full comparison, a row count only, or the Validator settings saved for each entity\n- brain_reindex: Rebuild the Enterprise brain schema graph across every SQL-capable agent\n- visualize_refresh: POST a scheduled Visualize refresh to Core Hub as the chronos module\n- corehub_backup: Ask Core Hub to back up to Gluesync Connect (POST /backup/scheduled-run as the chronos module)\n- pipeline_audit_start: Start the transactions audit of a pipeline (optional entity_ids; empty = the configured scope)\n- pipeline_audit_stop: Stop the transactions audit of a pipeline (optional entity_ids; empty = every entity)\n- pipeline_audit_group_start: Start the transactions audit of the entities of groups (group_ids required)\n- pipeline_audit_group_stop: Stop the transactions audit of the entities of groups (group_ids required)\n- pipeline_audit_purge: Purge old transactions audit ledger rows (optional audit_older_than_days, default the configured retention; optional entity_ids; repeats Core Hub calls until complete, up to a cap)")
    schedule: Optional[ScheduleConfig] = Field(None, description="User-friendly schedule configuration")
    cron_expression: Optional[str] = Field(None, description="Cron expression for scheduling (e.g., '0 0 * * *' for daily at midnight). Not required if schedule is provided.", example="0 0 * * *")
    pipeline_id: str = Field("", description="ID of the pipeline to operate on. Optional for ai_agent_run, brain_reindex, visualize_refresh, and corehub_backup.", example="pipeline-123")
    entity_ids: Optional[List[str]] = Field(None, description="List of entity IDs to operate on (required for entity operations)", example=["entity-456", "entity-789"])
    group_ids: Optional[List[str]] = Field(None, description="List of group IDs to operate on (required for group operations)", example=["group-123", "group-456"])
    with_snapshot: bool = Field(False, description=WITH_SNAPSHOT_DESCRIPTION)
    snapshot_write_method: str = Field("UPSERT", description="Write method for snapshot operations (UPSERT or INSERT)", pattern=_SNAPSHOT_WRITE_METHOD_PATTERN)
    enabled: bool = Field(True, description="Whether the job is enabled and should be executed according to schedule")
    is_cron_expression: bool = Field(False, description="Whether the job was created with a cron expression (true) or schedule configuration (false)")
    day_or: bool = Field(True, description=_DAY_OR_DESCRIPTION)
    chained_events: Optional[List[ChainedEventCreate]] = Field(
        None,
        description="Ordered list of additional tasks to fire after this job completes"
    )

    @validator("schedule", "cron_expression")
    def validate_schedule_options(cls, v, values):
        # Ensure either schedule or cron_expression is provided
        if "schedule" in values and "cron_expression" in values:
            if values["schedule"] is None and values["cron_expression"] is None:
                raise ValueError("Either schedule or cron_expression must be provided")
        return v

def validate_timezone_name(value):
    """IANA timezone name, or None. Blank counts as absent; unknown names raise (422)."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("timezone_name must be an IANA timezone name such as 'Europe/Rome'")
    name = value.strip()
    if not name:
        return None
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise ValueError(f"Unknown timezone_name '{name}': use an IANA name such as 'Europe/Rome'")
    return name


_TIMEZONE_NAME_DESCRIPTION = (
    "IANA timezone the cron expression is evaluated in (e.g. 'Europe/Rome'). "
    "Absent: the global 'timezone' setting. Unknown names are rejected with 422."
)


class JobCreate(JobBase):
    """Model for creating a new job (inherits all fields from JobBase)"""
    timezone_name: Optional[str] = Field(None, description=_TIMEZONE_NAME_DESCRIPTION, example="Europe/Rome")

    @field_validator("timezone_name", mode="before")
    @classmethod
    def _validate_timezone_name(cls, v):
        return validate_timezone_name(v)

    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "name": "Daily entity backup",
                "description": "Create a daily snapshot of critical entities",
                "task_type": "ENTITY_SNAPSHOT",
                "cron_expression": "0 0 * * *",
                "pipeline_id": "pipeline-123",
                "entity_ids": ["entity-456", "entity-789"],
                "with_snapshot": True,
                "enabled": True,
                "day_or": True
            }
        }
    )


class JobUpdate(AiAgentRunValidatorMixin, BaseModel):
    """Model for updating an existing job (all fields are optional)"""
    name: Optional[str] = Field(None, description="Updated name of the job", example="Updated daily entity backup")
    description: Optional[str] = Field(None, description="Updated description of the job", example="Updated description for the daily backup")
    task_type: Optional[TaskType] = Field(None, description="Updated type of task to perform (use lowercase values in API requests)")
    schedule: Optional[ScheduleConfig] = Field(None, description="Updated user-friendly schedule configuration")
    cron_expression: Optional[str] = Field(None, description="Updated cron expression. Not required if schedule is provided.", example="0 0 * * *")
    pipeline_id: Optional[str] = Field(None, description="Updated pipeline ID", example="pipeline-123")
    entity_ids: Optional[List[str]] = Field(None, description="List of entity IDs to operate on", example=["entity-456", "entity-789"])
    group_ids: Optional[List[str]] = Field(None, description="List of group IDs to operate on", example=["group-123", "group-456"])
    with_snapshot: Optional[bool] = Field(None, description=WITH_SNAPSHOT_DESCRIPTION)
    snapshot_write_method: Optional[str] = Field(None, description="Updated write method for snapshot operations (UPSERT or INSERT)", pattern=_SNAPSHOT_WRITE_METHOD_PATTERN)
    agent_id: Optional[str] = Field(None, description="Updated Query Studio agent ID")
    query_sql: Optional[str] = Field(None, description="Updated Query Studio SQL snapshot")
    saved_query_id: Optional[str] = Field(None, description="Updated Query Studio saved-query ID")
    query_read_only: Optional[bool] = Field(None, description="Updated Query Studio read-only flag (false requires harm acknowledgment in the UI)")
    agent_alias: Optional[str] = Field(None, description="Updated published AI agent alias")
    agent_version: Optional[int] = Field(None, description="Updated published AI agent version")
    agent_input: Optional[Dict[str, Any]] = Field(None, description="Updated AI run input template")
    prompt_template: Optional[str] = Field(None, description="Updated prompt template")
    payload_allow_list: Optional[List[str]] = Field(None, description="Updated payload allow-list")
    idempotency_key: Optional[str] = Field(None, description="Updated AI run idempotency key template")
    allow_ai_run_loop: Optional[bool] = Field(None, description="Updated AI_RUN_* loop toggle")
    validation_reconcile: Optional[bool] = Field(None, description="Updated Validator reconcile toggle (entity_validate)")
    validation_mode: Optional[str] = Field(None, description=f"Updated Validator mode. {_VALIDATION_MODE_DESCRIPTION}")
    audit_older_than_days: Optional[int] = Field(None, description="Updated purge age in days (pipeline_audit_purge)")
    viz_id: Optional[str] = Field(None, description="Updated visualization id (visualize_refresh)")
    visualize_parameters: Optional[Dict[str, str]] = Field(None, description="Updated Visualize refresh parameter map")
    enabled: Optional[bool] = Field(None, description="Updated enabled status")
    is_cron_expression: Optional[bool] = Field(None, description="Whether the job was created with a cron expression (true) or schedule configuration (false)")
    day_or: Optional[bool] = Field(None, description=f"Updated: {_DAY_OR_DESCRIPTION}")
    timezone_name: Optional[str] = Field(
        None,
        description=(
            "Updated IANA timezone of the schedule (e.g. 'Europe/Rome'). Absent: unchanged, except that a "
            "new cron expression or schedule adopts the global 'timezone' setting as before. "
            "Unknown names are rejected with 422."
        ),
        example="Europe/Rome",
    )
    chained_events: Optional[List[ChainedEventCreate]] = Field(None, description="Replace all chained events with this list (pass empty list to clear)")

    @field_validator("timezone_name", mode="before")
    @classmethod
    def _validate_timezone_name(cls, v):
        return validate_timezone_name(v)

    @field_validator("visualize_parameters", mode="before")
    @classmethod
    def _parse_visualize_parameters(cls, v):
        if v is None:
            return None
        return coerce_parameter_map(v)

    @field_validator("validation_mode", mode="before")
    @classmethod
    def _coerce_validation_mode(cls, v):
        # None keeps "not given" apart from a mode; the service stores an explicit null as full
        if v is None:
            return None
        return coerce_validation_mode(v)

    @field_validator("audit_older_than_days")
    @classmethod
    def _validate_audit_older_than_days(cls, v):
        # An update may omit task_type, so the age is checked on its own
        check_older_than_days(v)
        return v

    @model_validator(mode="after")
    def _validate_query_studio(self):
        """Validate Query Studio fields only when the update sets task_type to query_studio."""
        if self.task_type == TaskType.QUERY_STUDIO:
            require_query_studio_fields(self.task_type, self.agent_id, self.query_sql, self.saved_query_id)
        if self.task_type == TaskType.AI_AGENT_RUN:
            require_ai_agent_run_fields(
                self.task_type,
                self.agent_alias,
                self.prompt_template,
                self.payload_allow_list,
                self.agent_input,
                self.idempotency_key,
            )
        if self.task_type == TaskType.VISUALIZE_REFRESH:
            require_visualize_refresh_fields(self.task_type, self.viz_id)
        require_audit_purge_fields(self.task_type, self.audit_older_than_days)
        return self

    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "name": "Updated daily entity backup",
                "description": "Updated description",
                "task_type": "pipeline_stop",
                "schedule": {
                    "days_of_week": ["monday", "wednesday", "friday"],
                    "hour": 8,
                    "minute": 30
                },
                "snapshot_write_method": "INSERT",
                "enabled": True,
                "is_cron_expression": False,
                "day_or": True
            }
        }
    )


class Job(JobBase):
    """Complete job model with all fields (used for responses)"""
    id: int = Field(..., description="Unique identifier for the job", example=1)
    cron_job_identifier: str = Field(..., description="Unique identifier used in the crontab", example="gluesync_job_1")
    created_at: datetime = Field(..., description="Timestamp when the job was created")
    updated_at: datetime = Field(..., description="Timestamp when the job was last updated")
    last_run: Optional[datetime] = Field(None, description="Timestamp of the last execution (null if never run)")
    last_successful_run: Optional[datetime] = Field(None, description="Timestamp of the last successful execution (null if never run)")
    last_error_message: Optional[str] = Field(None, description="Error message from the last failed execution (null if last execution was successful)")
    last_run_error_time: Optional[datetime] = Field(None, description="Timestamp of the last error (null if no errors occurred)")
    next_run: Optional[datetime] = Field(None, description="Timestamp of the next scheduled execution")
    command: str = Field(..., description="Command that will be executed by the cron job", example="python play_pause.py resync --pipeline pipeline-123 --entity entity-456")
    schedule_days: List[str] = Field(default_factory=list, description="Array of days when the job is scheduled to run (e.g., ['monday', 'wednesday', 'friday'])")
    # Explicitly re-define snapshot_write_method to ensure it's included in the response
    snapshot_write_method: str = Field("UPSERT", description="Write method for snapshot operations (UPSERT or INSERT)", pattern=_SNAPSHOT_WRITE_METHOD_PATTERN)
    is_cron_expression: bool = Field(False, description="Whether the job was created with a cron expression (true) or schedule configuration (false)")
    day_or: bool = Field(True, description=_DAY_OR_DESCRIPTION)
    
    # Ensure schedule_days is always populated
    @validator('schedule_days', always=True)
    def extract_days_from_cron(cls, v, values):
        """Extract days from cron expression if schedule_days is empty"""
        # If we already have schedule_days, use them
        if v and isinstance(v, list):
            return v
            
        # If we have a cron expression, extract days from it
        cron = values.get('cron_expression')
        if not cron:
            return []  # Empty list if no cron expression
            
        try:
            # Parse cron expression (minute hour day_of_month month day_of_week)
            parts = cron.split()
            if len(parts) != 5:
                return []  # Invalid cron format
                
            dow_part = parts[4]  # 5th part is day of week
            
            # Map from cron day nums (0-6) to day names
            day_map = {
                "0": "sunday", "1": "monday", "2": "tuesday", "3": "wednesday",
                "4": "thursday", "5": "friday", "6": "saturday"
            }
            
            # Handle different dow formats
            if dow_part == "*":
                # All days
                return list(day_map.values())
            
            # Extract specific days
            result = []
            for day in dow_part.split(','):
                # Handle ranges (e.g., 1-5)
                if '-' in day:
                    start, end = day.split('-')
                    for d in range(int(start), int(end) + 1):
                        if str(d) in day_map:
                            result.append(day_map[str(d)])
                # Single day
                elif day in day_map:
                    result.append(day_map[day])
                    
            # Ensure we have at least one day in the result if dow_part is not '*'
            # but we couldn't extract any days (e.g., due to parsing issues)
            if not result and dow_part != "*" and dow_part.isdigit():
                day_num = int(dow_part)
                if 0 <= day_num <= 6 and str(day_num) in day_map:
                    result.append(day_map[str(day_num)])
                    
            return result
        except Exception as e:
            import logging
            logging.getLogger(__name__).error(f"Error extracting days from cron: {e}")
            return []  # Return empty array on error
    
    # Calculate next_run based on cron_expression
    @validator('next_run', always=True)
    def calculate_next_run(cls, v, values):
        """Calculate next run time based on cron expression"""
        # If next_run is already set, use it
        if v is not None:
            return v
            
        # Calculate based on cron expression
        cron = values.get('cron_expression')
        if not cron:
            return None  # No cron, no next_run
            
        try:
            # Get current time in the configured timezone
            tz = get_zone(get_env_timezone('UTC'))
            return next_cron_fire(cron, datetime.now(tz), tz, day_or=values.get('day_or') is not False)
        except Exception:
            # If the cron cannot be evaluated, return current time + 1 day as fallback
            # This ensures we at least have a value for next_run
            return datetime.now(timezone.utc) + timedelta(days=1)
    start_time: Optional[str] = Field(None, description="Scheduled start time for the job in the job's timezone", example="2025-04-14T23:19:46+02:00")
    timezone_name: Optional[str] = Field(None, description="Name of the timezone used for scheduling", example="Asia/Tokyo")
    chained_events: List[ChainedEventResponse] = Field(default_factory=list, description="Ordered chained events for this job")
    
    @validator('entity_ids', pre=True)
    def parse_entity_ids(cls, v):
        """Parse entity_ids from JSON string to list if it's a string"""
        if isinstance(v, str):
            try:
                return json.loads(v)
            except json.JSONDecodeError:
                return None
        return v
    
    @validator('group_ids', pre=True)
    def parse_group_ids(cls, v):
        """Parse group_ids from JSON string to list if it's a string"""
        if isinstance(v, str):
            try:
                return json.loads(v)
            except json.JSONDecodeError:
                return None
        return v
    
    model_config = ConfigDict(
        from_attributes = True,
        json_schema_extra = {
            "example": {
                "id": 1,
                "name": "Daily entity backup",
                "description": "Create a daily snapshot of critical entities",
                "task_type": "ENTITY_SNAPSHOT",
                "cron_expression": "0 0 * * *",
                "pipeline_id": "pipeline-123",
                "entity_ids": ["entity-456", "entity-789"],
                "with_snapshot": True,
                "snapshot_write_method": "UPSERT",
                "enabled": True,
                "day_or": True,
                "command": "python3 play_pause.py resync --pipeline pipeline-123 --entity entity-456,entity-789",
                "cron_job_identifier": "gluesync_job_1",
                "created_at": "2025-03-20T10:00:00+02:00",
                "updated_at": "2025-03-20T10:00:00+02:00",
                "last_run": "2025-03-20T00:00:00+02:00",
                "last_successful_run": "2025-03-20T00:00:00+02:00",
                "last_error_message": None,
                "last_run_error_time": None,
                "next_run": "2025-03-21T00:00:00+02:00",
                "schedule_days": ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"],
                "start_time": "2025-04-14T23:19:46+0200"
            }
        }
    )
    
    @field_serializer('created_at', 'updated_at', 'last_run', 'last_successful_run', 'last_run_error_time', 'next_run')
    def serialize_datetime(self, dt: Optional[datetime], info) -> Optional[str]:
        if dt is None:
            return None
        
        # Get the job's timezone or use settings timezone as fallback
        tz = None
        if hasattr(self, 'timezone_name') and self.timezone_name:
            try:
                tz = get_zone(self.timezone_name)
            except Exception:
                pass
        
        # Fallback to settings timezone if job doesn't have one
        if tz is None:
            try:
                tz = get_zone(get_env_timezone('UTC'))
            except Exception:
                tz = timezone.utc
        
        # Ensure datetime has timezone information
        # If no timezone info, assume it's in UTC
        dt = as_utc(dt)
        
        # Convert to the job's timezone
        dt_in_timezone = dt.astimezone(tz)
        
        # Return consistent ISO8601 format with colon in offset for all fields
        return dt_in_timezone.isoformat()
    
    @field_serializer('start_time')
    def serialize_start_time(self, start_time: Optional[str], info) -> Optional[str]:
        if start_time is None:
            return None
        
        # If it's already a properly formatted string with timezone, parse and reformat
        try:
            # Parse the datetime string
            if isinstance(start_time, str):
                # Handle various formats
                dt = datetime.fromisoformat(start_time.replace('Z', '+00:00'))
            elif isinstance(start_time, datetime):
                dt = start_time
            else:
                return start_time
            
            # Get the job's timezone
            tz = None
            if hasattr(self, 'timezone_name') and self.timezone_name:
                try:
                    tz = get_zone(self.timezone_name)
                except Exception:
                    pass
            
            # Fallback to settings timezone
            if tz is None:
                try:
                    tz = get_zone(get_env_timezone('UTC'))
                except Exception:
                    tz = timezone.utc
            
            # Ensure datetime has timezone information
            dt = as_utc(dt)
            
            # Convert to the job's timezone
            dt_in_timezone = dt.astimezone(tz)
            
            # Return consistent ISO8601 format
            return dt_in_timezone.isoformat()
        except Exception:
            # If we can't parse it, return as is
            return start_time


class JobList(BaseModel):
    """Model for paginated list of jobs"""
    items: List[Job] = Field(..., description="List of job objects")
    total: int = Field(..., description="Total number of jobs (without pagination)")
    
    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "items": [
                    {
                        "id": 1,
                        "name": "Daily entity backup",
                        "description": "Create a daily snapshot of critical entities",
                        "task_type": "ENTITY_SNAPSHOT",
                        "cron_expression": "0 0 * * *",
                        "pipeline_id": "pipeline-123",
                        "entity_ids": ["entity-456", "entity-789"],
                        "with_snapshot": True,
                        "snapshot_write_method": "UPSERT",
                        "enabled": True,
                        "command": "python3 play_pause.py resync --pipeline pipeline-123 --entity entity-456,entity-789",
                        "cron_job_identifier": "gluesync_job_1",
                        "created_at": "2025-03-20T10:00:00Z",
                        "updated_at": "2025-03-20T10:00:00Z",
                        "last_run": "2025-03-20T00:00:00Z",
                        "last_successful_run": "2025-03-20T00:00:00Z",
                        "last_error_message": None,
                        "last_run_error_time": None,
                        "next_run": "2025-03-21T00:00:00Z"
                    }
                ],
                "total": 1
            }
        }
    )


class ErrorResponse(BaseModel):
    """Model for error responses"""
    detail: str = Field(..., description="Error message with details about the problem")
    
    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "detail": "Job with ID 123 not found"
            }
        }
    )


class OperationResponse(BaseModel):
    """Model for operation responses"""
    success: bool = Field(..., description="Whether the operation was successful")
    message: str = Field(..., description="Message describing the result of the operation")
    data: Optional[Dict[str, Any]] = Field(None, description="Optional data returned by the operation")


class SettingBase(BaseModel):
    """Base model for setting fields"""
    key: str = Field(..., description="Unique key for the setting", example="timezone")
    value: Optional[str] = Field(None, description="Value of the setting", example="America/New_York")
    description: Optional[str] = Field(None, description="Description of what the setting controls", example="Timezone used for scheduling jobs")


class SettingCreate(SettingBase):
    """Model for creating a new setting"""
    pass


class SettingUpdate(BaseModel):
    """Model for updating an existing setting"""
    value: Optional[str] = Field(..., description="New value for the setting", example="America/New_York")
    description: Optional[str] = Field(None, description="Updated description")


class Setting(SettingBase):
    """Complete setting model with all fields (used for responses)"""
    id: int = Field(..., description="Unique identifier for the setting")
    created_at: datetime = Field(..., description="Timestamp when the setting was created")
    updated_at: datetime = Field(..., description="Timestamp when the setting was last updated")
    
    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "id": 1,
                "key": "timezone",
                "value": "America/New_York",
                "description": "Timezone used for scheduling jobs",
                "created_at": "2025-05-09T10:00:00Z",
                "updated_at": "2025-05-09T14:30:00Z"
            }
        }
    )


class SettingsList(BaseModel):
    """Model for a list of settings"""
    items: List[Setting] = Field(..., description="List of setting objects")
    total: int = Field(..., description="Total number of settings")
    
    model_config = ConfigDict(
        json_schema_extra = {
            "example": {
                "items": [
                    {
                        "id": 1,
                        "key": "timezone",
                        "value": "America/New_York",
                        "description": "Timezone used for scheduling jobs",
                        "created_at": "2025-05-09T10:00:00Z",
                        "updated_at": "2025-05-09T14:30:00Z"
                    }
                ],
                "total": 1
            }
        }
    )
