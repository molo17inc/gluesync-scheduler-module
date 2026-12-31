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

import enum
from datetime import datetime
from sqlalchemy import Column, Integer, String, Enum, Text, Boolean, ForeignKey
from sqlalchemy.sql.expression import text, true
from sqlalchemy.sql.sqltypes import TIMESTAMP

from gluesync_scheduler.config.settings import settings
from gluesync_scheduler.db.database import Base
from gluesync_scheduler.models.entity_validation import VALIDATION_MODE_FULL
from gluesync_scheduler.models.utc_datetime import UTCDateTime


class TaskType(enum.Enum):
    ENTITY_START = "entity_start"
    ENTITY_STOP = "entity_stop"
    PIPELINE_START = "pipeline_start"
    PIPELINE_STOP = "pipeline_stop"
    ENTITY_SNAPSHOT = "entity_snapshot"
    PIPELINE_SNAPSHOT = "pipeline_snapshot"
    GROUP_START = "group_start"
    GROUP_STOP = "group_stop"
    GROUP_SNAPSHOT = "group_snapshot"
    ENTITY_REDO = "entity_redo"
    PIPELINE_REDO = "pipeline_redo"
    GROUP_REDO = "group_redo"
    PIPELINE_ENTER_MAINTENANCE = "pipeline_enter_maintenance"
    PIPELINE_EXIT_MAINTENANCE = "pipeline_exit_maintenance"
    PIPELINE_AUDIT_START = "pipeline_audit_start"
    PIPELINE_AUDIT_STOP = "pipeline_audit_stop"
    PIPELINE_AUDIT_GROUP_START = "pipeline_audit_group_start"
    PIPELINE_AUDIT_GROUP_STOP = "pipeline_audit_group_stop"
    PIPELINE_AUDIT_PURGE = "pipeline_audit_purge"
    QUERY_STUDIO = "query_studio"
    AI_AGENT_RUN = "ai_agent_run"
    ENTITY_VALIDATE = "entity_validate"
    BRAIN_REINDEX = "brain_reindex"
    VISUALIZE_REFRESH = "visualize_refresh"
    CORE_HUB_BACKUP = "corehub_backup"


# API description of with_snapshot in jobs, chained events and trigger flow events
WITH_SNAPSHOT_DESCRIPTION = (
    "Whether to include a snapshot. group_redo runs one only when this is true; "
    "entity_redo and pipeline_redo always run one"
)


# The actions that change the state of a pipeline, or part of it, so that the last one counts.
# A redo restarts its target, a snapshot stops it first.
STATE_TASK_TYPES = frozenset({
    TaskType.ENTITY_START, TaskType.ENTITY_STOP,
    TaskType.PIPELINE_START, TaskType.PIPELINE_STOP,
    TaskType.GROUP_START, TaskType.GROUP_STOP,
    TaskType.ENTITY_SNAPSHOT, TaskType.PIPELINE_SNAPSHOT, TaskType.GROUP_SNAPSHOT,
    TaskType.ENTITY_REDO, TaskType.PIPELINE_REDO, TaskType.GROUP_REDO,
    TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE,
    TaskType.PIPELINE_AUDIT_START, TaskType.PIPELINE_AUDIT_STOP,
    TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP,
})

QUERY_STUDIO_SQL_PREVIEW_LEN = 200


QUERY_STUDIO_AGENT_ID = "agent_id"
QUERY_STUDIO_SQL = "query_sql"
QUERY_STUDIO_SAVED_ID = "saved_query_id"
QUERY_STUDIO_READ_ONLY = "query_read_only"


def preview_query_sql(query_sql, limit=QUERY_STUDIO_SQL_PREVIEW_LEN):
    """Return a truncated SQL preview for logs (never dump huge queries)."""
    if not query_sql:
        return ""
    text = str(query_sql)
    if len(text) <= limit:
        return text
    return text[:limit] + "..."


# The fields of a request body, to the internal API or to Core Hub, that hold a user's SQL or AI agent input.
_USER_INPUT_FIELDS = frozenset({QUERY_STUDIO_SQL, "sql", "input", "agent_input", "prompt_template"})


def payload_for_logs(payload):
    """Return the request body as it may be logged: a user's SQL and AI agent input are truncated."""
    if not isinstance(payload, dict):
        return payload
    return {
        key: preview_query_sql(value) if value and key in _USER_INPUT_FIELDS else value
        for key, value in payload.items()
    }


def stripped_or_none(value):
    """Return a stripped string, or None if the value is empty/missing."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _nonempty(value):
    """True when value has non-whitespace content."""
    return bool(stripped_or_none(value))


def coerce_query_read_only(value, default=True) -> bool:
    """True (SELECT-only) unless the user explicitly opted into writes."""
    if value is None:
        return bool(default)
    return bool(value)


def query_read_only_of(obj, default=True) -> bool:
    """Read query_read_only from a job/event-like object, defaulting True."""
    return coerce_query_read_only(getattr(obj, QUERY_STUDIO_READ_ONLY, default), default)


def query_studio_http_payload(obj):
    """Build the internal Chronos Query Studio JSON body from a job/event object."""
    payload = {
        QUERY_STUDIO_AGENT_ID: getattr(obj, QUERY_STUDIO_AGENT_ID, None),
        QUERY_STUDIO_SQL: getattr(obj, QUERY_STUDIO_SQL, None),
        QUERY_STUDIO_READ_ONLY: query_read_only_of(obj),
    }
    saved = getattr(obj, QUERY_STUDIO_SAVED_ID, None)
    if saved:
        payload[QUERY_STUDIO_SAVED_ID] = saved
    return payload


def require_query_studio_fields(task_type, agent_id, query_sql, saved_query_id=None):
    """Validate QUERY_STUDIO fields.

    agent_id is always required. Either query_sql or saved_query_id (or both)
    must be non-empty. Custom query: saved_query_id null + query_sql required.
    Saved query: saved_query_id set; query_sql is an optional snapshot of the
    SQL at save time (the UI always sends it, but missing SQL is still accepted).
    entity_ids / group_ids / with_snapshot are ignored for this task type.
    """
    if task_type != TaskType.QUERY_STUDIO:
        return
    if not _nonempty(agent_id):
        raise ValueError("query_studio requires a non-empty agent_id")
    if not _nonempty(query_sql) and not _nonempty(saved_query_id):
        raise ValueError("query_studio requires a non-empty query_sql or saved_query_id")


class ScheduledJob(Base):
    __tablename__ = "scheduled_jobs"
    
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    description = Column(String, nullable=True)
    task_type = Column(Enum(TaskType), nullable=False)
    cron_expression = Column(String, nullable=False)
    pipeline_id = Column(String, nullable=False)
    entity_ids = Column(Text, nullable=True)
    group_ids = Column(Text, nullable=True)
    with_snapshot = Column(Boolean, default=False)
    snapshot_write_method = Column(String, nullable=False, default='UPSERT')
    agent_id = Column(String, nullable=True)
    query_sql = Column(Text, nullable=True)
    saved_query_id = Column(String, nullable=True)
    query_read_only = Column(Boolean, default=True, nullable=False)
    agent_alias = Column(String, nullable=True)
    agent_version = Column(Integer, nullable=True)
    agent_input = Column(Text, nullable=True)
    prompt_template = Column(Text, nullable=True)
    payload_allow_list = Column(Text, nullable=True)
    idempotency_key = Column(String, nullable=True)
    allow_ai_run_loop = Column(Boolean, default=False, nullable=False)
    validation_reconcile = Column(Boolean, default=False, nullable=False)
    validation_mode = Column(String, default=VALIDATION_MODE_FULL, nullable=False, server_default=VALIDATION_MODE_FULL)
    viz_id = Column(String, nullable=True)
    visualize_parameters = Column(Text, nullable=True)
    audit_older_than_days = Column(Integer, nullable=True)
    enabled = Column(Boolean, default=True)
    command = Column(Text, nullable=False)
    cron_job_identifier = Column(String, nullable=False, unique=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))
    last_run = Column(UTCDateTime, nullable=True)
    next_run = Column(UTCDateTime, nullable=True)
    last_successful_run = Column(UTCDateTime, nullable=True)
    last_error_message = Column(Text, nullable=True)
    last_run_error_time = Column(UTCDateTime, nullable=True)
    start_time = Column(String, nullable=True)
    timezone_name = Column(String, nullable=True)
    is_cron_expression = Column(Boolean, default=False, nullable=False)
    day_or = Column(Boolean, default=True, nullable=False, server_default=true())
    # Fire time of a run missed while Chronos was down, until its replay has run (see plan_missed_runs). Stored by
    # the job load, or by a run before it that would hide the miss (see JobService._keep_missed_run)
    missed_run_at = Column(UTCDateTime, nullable=True)
    # True: missed_run_at is when a later run began that succeeded. It is sent again only if the replay of an
    # older missed run, which still waits, undoes it
    missed_run_succeeded = Column(Boolean, nullable=True)
    # True, with missed_run_succeeded: that replay is sent, so the job is to be sent again
    missed_run_undone = Column(Boolean, nullable=True)

    def forget_missed_run(self) -> None:
        for column, value in NO_MISSED_RUN.items():
            setattr(self, column, value)


NO_MISSED_RUN = {"missed_run_at": None, "missed_run_succeeded": None, "missed_run_undone": None}


class BegunRun(Base):
    """A scheduled run in progress whose command must not be sent twice, until its outcome is stored (see killed_runs)."""
    __tablename__ = "begun_runs"

    id = Column(Integer, primary_key=True)
    job_id = Column(Integer, ForeignKey("scheduled_jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    began_at = Column(UTCDateTime, nullable=False)
    due_at = Column(UTCDateTime, nullable=True)  # the fire time that it replays, None when it runs on time
    run_id = Column(String(36), nullable=True)  # of its run events
    action = Column(String(64), nullable=True)  # a hash of what the job did in this run: an edit may change it since


class ExecutionMode(enum.Enum):
    ASYNC = "async"
    SYNC = "sync"


class ChainedJobEvent(Base):
    __tablename__ = "chained_job_events"

    id = Column(Integer, primary_key=True, index=True)
    parent_job_id = Column(Integer, ForeignKey("scheduled_jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    position = Column(Integer, nullable=False)  # 0-based ordering
    task_type = Column(Enum(TaskType), nullable=False)
    pipeline_id = Column(String, nullable=False)
    entity_ids = Column(Text, nullable=True)   # JSON array
    group_ids = Column(Text, nullable=True)    # JSON array
    with_snapshot = Column(Boolean, default=False)
    snapshot_write_method = Column(String, nullable=False, default="UPSERT")
    agent_id = Column(String, nullable=True)
    query_sql = Column(Text, nullable=True)
    saved_query_id = Column(String, nullable=True)
    query_read_only = Column(Boolean, default=True, nullable=False)
    agent_alias = Column(String, nullable=True)
    agent_version = Column(Integer, nullable=True)
    agent_input = Column(Text, nullable=True)
    prompt_template = Column(Text, nullable=True)
    payload_allow_list = Column(Text, nullable=True)
    idempotency_key = Column(String, nullable=True)
    allow_ai_run_loop = Column(Boolean, default=False, nullable=False)
    validation_reconcile = Column(Boolean, default=False, nullable=False)
    validation_mode = Column(String, default=VALIDATION_MODE_FULL, nullable=False, server_default=VALIDATION_MODE_FULL)
    viz_id = Column(String, nullable=True)
    visualize_parameters = Column(Text, nullable=True)
    audit_older_than_days = Column(Integer, nullable=True)
    execution_mode = Column(Enum(ExecutionMode), nullable=False, default=ExecutionMode.ASYNC)
    webhook_timeout_seconds = Column(Integer, nullable=False, default=3600)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))


class TriggerFlow(Base):
    __tablename__ = "trigger_flows"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, nullable=False)
    description = Column(String, nullable=True)
    enabled = Column(Boolean, default=True, nullable=False)
    platform_event = Column(String, nullable=True)
    routing = Column(String, nullable=True, doc="origin or broadcast; null means broadcast")
    secret_token = Column(String, nullable=False)
    last_triggered = Column(TIMESTAMP(timezone=True), nullable=True)
    last_successful_trigger = Column(TIMESTAMP(timezone=True), nullable=True)
    last_error_message = Column(Text, nullable=True)
    last_trigger_error_time = Column(TIMESTAMP(timezone=True), nullable=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))


class TriggerFlowEvent(Base):
    __tablename__ = "trigger_flow_events"

    id = Column(Integer, primary_key=True, index=True)
    trigger_flow_id = Column(Integer, ForeignKey("trigger_flows.id", ondelete="CASCADE"), nullable=False, index=True)
    position = Column(Integer, nullable=False)
    task_type = Column(Enum(TaskType), nullable=False)
    pipeline_id = Column(String, nullable=False)
    entity_ids = Column(Text, nullable=True)    # JSON array
    group_ids = Column(Text, nullable=True)     # JSON array
    with_snapshot = Column(Boolean, default=False)
    snapshot_write_method = Column(String, nullable=False, default="UPSERT")
    agent_id = Column(String, nullable=True)
    query_sql = Column(Text, nullable=True)
    saved_query_id = Column(String, nullable=True)
    query_read_only = Column(Boolean, default=True, nullable=False)
    agent_alias = Column(String, nullable=True)
    agent_version = Column(Integer, nullable=True)
    agent_input = Column(Text, nullable=True)
    prompt_template = Column(Text, nullable=True)
    payload_allow_list = Column(Text, nullable=True)
    idempotency_key = Column(String, nullable=True)
    allow_ai_run_loop = Column(Boolean, default=False, nullable=False)
    validation_reconcile = Column(Boolean, default=False, nullable=False)
    validation_mode = Column(String, default=VALIDATION_MODE_FULL, nullable=False, server_default=VALIDATION_MODE_FULL)
    viz_id = Column(String, nullable=True)
    visualize_parameters = Column(Text, nullable=True)
    audit_older_than_days = Column(Integer, nullable=True)
    execution_mode = Column(Enum(ExecutionMode), nullable=False, default=ExecutionMode.ASYNC)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))


class Setting(Base):
    """Model for storing application settings as key-value pairs"""
    __tablename__ = "settings"
    
    id = Column(Integer, primary_key=True, index=True)
    key = Column(String, nullable=False, unique=True, index=True)
    value = Column(String, nullable=True)
    description = Column(String, nullable=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))


class TriggerFlowExecutionLog(Base):
    """Stores the last few execution logs for a trigger flow."""
    __tablename__ = "trigger_flow_execution_logs"

    id = Column(Integer, primary_key=True, index=True)
    trigger_flow_id = Column(Integer, ForeignKey("trigger_flows.id", ondelete="CASCADE"), nullable=False, index=True)
    status = Column(String, nullable=False)  # "success" | "failed" | "queued" | "skipped"
    source = Column(String, nullable=True)   # "manual" | "platform_event" | "webhook"
    error_message = Column(Text, nullable=True)
    duration_ms = Column(Integer, nullable=True)
    triggered_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=text("CURRENT_TIMESTAMP"), onupdate=text("CURRENT_TIMESTAMP"))
