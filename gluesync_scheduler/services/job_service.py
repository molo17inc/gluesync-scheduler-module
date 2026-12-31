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

import hashlib
import json
import time
import logging
import os
import requests
import uuid
from datetime import datetime, timezone, tzinfo
from typing import Dict, List, Optional, Tuple, Any, Union

from fastapi import HTTPException, status
from croniter import croniter
from sqlalchemy import and_, or_
from sqlalchemy.orm import Session

from gluesync_scheduler.core import metrics as chronos_metrics
from gluesync_scheduler.models.models import NO_MISSED_RUN, STATE_TASK_TYPES, ScheduledJob, TaskType, Setting, ChainedJobEvent, ExecutionMode, require_query_studio_fields, query_read_only_of, query_studio_http_payload, payload_for_logs, QUERY_STUDIO_AGENT_ID, QUERY_STUDIO_SQL, QUERY_STUDIO_SAVED_ID
from gluesync_scheduler.models.ai_agent_run import (
    ai_agent_run_http_payload,
    ai_agent_run_orm_kwargs,
    pipeline_path_id,
    require_ai_agent_run_fields,
)
from gluesync_scheduler.models.entity_validation import (
    VALIDATION_MODE,
    VALIDATION_MODE_FULL,
    VALIDATION_RECONCILE,
    entity_validation_http_payload,
    entity_validation_orm_kwargs,
    require_entity_validation_fields,
    require_validation_mode_reconcile,
    validation_http_timeout_seconds,
    validation_mode_of,
)
from gluesync_scheduler.models.visualize_refresh import (
    require_visualize_refresh_fields,
    visualize_internal_payload,
    visualize_refresh_orm_kwargs,
)
from gluesync_scheduler.models.corehub_backup import corehub_backup_internal_payload
from gluesync_scheduler.models.transactions_audit import (
    audit_purge_internal_payload,
    audit_purge_orm_kwargs,
    purge_http_timeout_seconds,
)
from gluesync_scheduler.models.schemas import JobCreate, JobUpdate, Job, ScheduleConfig, ChainedEventResponse
from gluesync_scheduler.services.pipeline_changes import (
    change_of, chained_events_change_pipelines, changes_of, may_be_undone,
)
from gluesync_scheduler.services.scheduler_service import scheduler_service
from gluesync_scheduler.core.internal_auth import internal_headers, internal_http_timeout_seconds
from gluesync_scheduler.models.redo import REDO_TASK_TYPES, redo_http_timeout_seconds
from gluesync_scheduler.core import run_context
from gluesync_scheduler.core.job_changes import catch_up_ended, job_changes
from gluesync_scheduler.core.runs_in_progress import JobRun, end_job_run, job_runs_in_progress, start_job_run, track_job_run
from gluesync_scheduler.core.stop_signal import RunLeftToNextStart, is_stopping
from gluesync_scheduler.core.cron_weekdays import cron_weekday_names, cron_weekdays
from gluesync_scheduler.services import killed_runs, run_events
from gluesync_scheduler.core.timezone_utils import as_utc, firing_timezone_name, get_env_timezone, get_zone, next_cron_fire

logger = logging.getLogger(__name__)

_MAINTENANCE = (TaskType.PIPELINE_ENTER_MAINTENANCE, TaskType.PIPELINE_EXIT_MAINTENANCE)
# Tasks that undo each other: of two runs, the one that was due last decides the state of the target
_OPPOSITES = [
    _MAINTENANCE,
    (TaskType.PIPELINE_STOP, TaskType.PIPELINE_START),
    (TaskType.ENTITY_STOP, TaskType.ENTITY_START),
    (TaskType.GROUP_STOP, TaskType.GROUP_START),
]
_STOPS = (TaskType.PIPELINE_STOP, TaskType.ENTITY_STOP, TaskType.GROUP_STOP)
_SNAPSHOTS = (TaskType.PIPELINE_SNAPSHOT, TaskType.ENTITY_SNAPSHOT, TaskType.GROUP_SNAPSHOT)
_OPPOSITE_OF = {task: other for pair in _OPPOSITES for task, other in (pair, pair[::-1])}

_DOW_MAP = {
    "sunday": 0, "monday": 1, "tuesday": 2, "wednesday": 3,
    "thursday": 4, "friday": 5, "saturday": 6,
}
_REVERSE_DOW_MAP = {str(v): k for k, v in _DOW_MAP.items()}
_ISO_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S%z"
_GROUP_TASK_TYPES = [
    TaskType.GROUP_START, TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT, TaskType.GROUP_REDO,
]
# Audit group tasks carry group_ids but run through the internal audit route (one Core Hub
# call per group), not through the entity-by-entity group operation of _GROUP_TASK_TYPES.
_AUDIT_GROUP_TASK_TYPES = [TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP]
_SNAPSHOT_FLAG_TASKS = [
    TaskType.PIPELINE_START,
    TaskType.ENTITY_START,
    TaskType.PIPELINE_REDO,
    TaskType.ENTITY_REDO,
    TaskType.GROUP_REDO,
]
_SNAPSHOT_WRITE_METHOD_TASKS = [
    TaskType.PIPELINE_SNAPSHOT,
    TaskType.ENTITY_SNAPSHOT,
    TaskType.PIPELINE_REDO,
    TaskType.ENTITY_REDO,
    TaskType.GROUP_REDO,
]


def _with_core_hub_reason(message: Optional[str], pipeline_id: Optional[str], since: float) -> Optional[str]:
    """Add the reason Core Hub gave for refusing a command during this run, when there is one."""
    from gluesync_scheduler.core.play_pause import recent_core_hub_error
    reason = recent_core_hub_error(pipeline_id, since)
    if not reason or (message and reason.split(": ", 1)[-1] in message):
        return message
    return f"{message} ({reason})" if message else reason


def _day_to_str(day) -> str:
    return day.lower() if isinstance(day, str) else day.value.lower()


def _days_of_week_to_cron_values(days_of_week) -> list:
    """Convert day names/enums to cron DOW numbers as strings."""
    if not days_of_week:
        return ["*"]
    dow_values = []
    for day in days_of_week:
        day_str = _day_to_str(day)
        if day_str in _DOW_MAP:
            dow_values.append(str(_DOW_MAP[day_str]))
    return dow_values


def _build_cron_from_schedule_parts(minute, hour, days_of_week) -> str:
    if minute is None or hour is None:
        raise ValueError("Schedule must include both hour and minute")
    dow_string = ",".join(_days_of_week_to_cron_values(days_of_week))
    return f"{minute} {hour} * * {dow_string}"


def _parse_json_list_field(raw_value, field_name: str, warn: bool = True) -> list:
    if not raw_value:
        return []
    try:
        return json.loads(raw_value)
    except json.JSONDecodeError as e:
        if warn:
            logger.warning(f"Could not parse {field_name} JSON: {raw_value}, error: {e}")
        return []


def _response_detail(response) -> Optional[str]:
    """Extract FastAPI's `detail` (or a plain `message`) from an error body."""
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    detail = body.get("detail") or body.get("message")
    if isinstance(detail, str) and detail.strip():
        return detail.strip()
    return None


# What a job or a chained event does: the columns that the two have in common
_ACTION_COLUMNS = sorted(
    set(ScheduledJob.__table__.columns.keys()) & set(ChainedJobEvent.__table__.columns.keys())
    - {"id", "created_at", "updated_at"})


def _comparable(column: str, value):
    """The value of an action column, alike for the ways to store the same: a form may send every field."""
    if column in ("entity_ids", "group_ids"):
        try:
            value = sorted(str(each) for each in json.loads(value or "[]") or ())
        except (TypeError, ValueError):
            return value
    return None if value is False or value in ("", [], "[]", "{}", "null") else value  # 0 is a value


def _chained_event_orm(parent_job_id: int, pos: int, ce) -> ChainedJobEvent:
    return ChainedJobEvent(
        parent_job_id=parent_job_id,
        position=pos,
        task_type=ce.task_type,
        pipeline_id=ce.pipeline_id,
        entity_ids=json.dumps(ce.entity_ids) if ce.entity_ids else None,
        group_ids=json.dumps(ce.group_ids) if ce.group_ids else None,
        with_snapshot=ce.with_snapshot,
        snapshot_write_method=ce.snapshot_write_method,
        agent_id=ce.agent_id,
        query_sql=ce.query_sql,
        saved_query_id=ce.saved_query_id,
        query_read_only=query_read_only_of(ce),
        execution_mode=ExecutionMode(ce.execution_mode.value),
        webhook_timeout_seconds=ce.webhook_timeout_seconds,
        **ai_agent_run_orm_kwargs(ce),
        **entity_validation_orm_kwargs(ce),
        **visualize_refresh_orm_kwargs(ce),
        **audit_purge_orm_kwargs(ce),
    )


def _validate_query_studio_chain(task_type, agent_id, query_sql, saved_query_id, chained_events) -> None:
    require_query_studio_fields(task_type, agent_id, query_sql, saved_query_id)
    if chained_events:
        for ce in chained_events:
            require_query_studio_fields(ce.task_type, ce.agent_id, ce.query_sql, ce.saved_query_id)


def _validate_ai_agent_run_chain(job_data) -> None:
    require_ai_agent_run_fields(
        job_data.task_type,
        getattr(job_data, "agent_alias", None),
        getattr(job_data, "prompt_template", None),
        getattr(job_data, "payload_allow_list", None),
        getattr(job_data, "agent_input", None),
        getattr(job_data, "idempotency_key", None),
    )
    if job_data.chained_events:
        for ce in job_data.chained_events:
            require_ai_agent_run_fields(
                ce.task_type,
                getattr(ce, "agent_alias", None),
                getattr(ce, "prompt_template", None),
                getattr(ce, "payload_allow_list", None),
                getattr(ce, "agent_input", None),
                getattr(ce, "idempotency_key", None),
            )


def _validate_entity_validation_chain(task_type, entity_ids, chained_events) -> None:
    require_entity_validation_fields(task_type, entity_ids)
    if chained_events:
        for ce in chained_events:
            require_entity_validation_fields(ce.task_type, ce.entity_ids)


_SINGLE_TASK_ACTIONS = {
    TaskType.GROUP_REDO: "redo-group",
    TaskType.PIPELINE_ENTER_MAINTENANCE: "enter-maintenance",
    TaskType.PIPELINE_EXIT_MAINTENANCE: "exit-maintenance",
    TaskType.QUERY_STUDIO: "query-studio",
    TaskType.AI_AGENT_RUN: "ai-agent-run",
    TaskType.ENTITY_VALIDATE: "validate",
    TaskType.BRAIN_REINDEX: "brain-reindex",
    TaskType.VISUALIZE_REFRESH: "visualize-refresh",
    TaskType.CORE_HUB_BACKUP: "corehub-backup",
    TaskType.PIPELINE_AUDIT_START: "audit-start",
    TaskType.PIPELINE_AUDIT_STOP: "audit-stop",
    TaskType.PIPELINE_AUDIT_GROUP_START: "audit-group-start",
    TaskType.PIPELINE_AUDIT_GROUP_STOP: "audit-group-stop",
    TaskType.PIPELINE_AUDIT_PURGE: "audit-purge",
}


def _task_type_to_action(task_type) -> Optional[str]:
    if task_type in [TaskType.PIPELINE_START, TaskType.ENTITY_START, TaskType.GROUP_START]:
        return "play"
    if task_type in [TaskType.PIPELINE_STOP, TaskType.ENTITY_STOP, TaskType.GROUP_STOP]:
        return "pause"
    if task_type in [TaskType.PIPELINE_SNAPSHOT, TaskType.ENTITY_SNAPSHOT]:
        return "one-time-snapshot"
    if task_type in [TaskType.GROUP_SNAPSHOT]:
        return "one-time-snapshot-group"
    if task_type in [TaskType.PIPELINE_REDO, TaskType.ENTITY_REDO]:
        return "redo"
    return _SINGLE_TASK_ACTIONS.get(task_type)



def _store_optional_json(update_data: dict, key: str) -> None:
    """JSON-encode a present field. Empty values are stored as None."""
    if key not in update_data:
        return
    value = update_data[key]
    update_data[key] = json.dumps(value) if value else None


class JobService:
    """Service for managing scheduled jobs"""

    def __init__(self, db: Session):
        self.db = db
        # Use the singleton scheduler service instance
        self.scheduler_service = scheduler_service
    
    def _get_configured_timezone(self) -> str:
        """Get the current configured timezone from database or environment.
        
        Returns:
            The timezone string (e.g., 'Asia/Taipei', 'UTC')
        """
        # First try to get from database
        timezone_setting = self.db.query(Setting).filter(Setting.key == "timezone").first()
        if timezone_setting and timezone_setting.value:
            timezone_name = timezone_setting.value
            logger.info(f"Retrieved timezone from database: {timezone_name}")
        else:
            # Fall back to environment variable
            timezone_name = get_env_timezone('UTC')
            logger.info(f"Retrieved timezone from environment: {timezone_name}")
        
        # Validate the timezone
        try:
            get_zone(timezone_name)
            return timezone_name
        except Exception as e:
            logger.error(f"Invalid timezone configured: {timezone_name}. Error: {str(e)}")
            logger.warning("Falling back to UTC timezone")
            return 'UTC'
        
    def _extract_days_from_cron(self, cron_expression: str) -> List[str]:
        """Extract days of week from cron expression and convert to day names
        
        Args:
            cron_expression: Cron expression to parse
            
        Returns:
            List of day names (e.g., ['monday', 'wednesday', 'friday'])
        """
        if not cron_expression:
            return []  # Empty array if no cron expression
            
        try:
            # Parse the cron expression
            # Format: minute hour day_of_month month day_of_week
            parts = cron_expression.split()
            if len(parts) != 5:
                logger.warning(f"Invalid cron expression format: {cron_expression}")
                return []
                
            return cron_weekday_names(parts[4])
        except Exception as e:
            logger.error(f"Error parsing cron expression: {e}")
            return []  # Return empty array on error

    def _apply_timezone_to_job(self, job_model: Job, db_job: ScheduledJob) -> Job:
        """
        Apply timezone information to job dates
        
        Args:
            job_model: The Pydantic model to update
            db_job: The database job with timezone information
            
        Returns:
            Updated job model with proper timezone info
        """
        # Add schedule days
        job_model.schedule_days = self._extract_days_from_cron(db_job.cron_expression)
        
        # If we have timezone information and dates, ensure they're properly formatted
        if hasattr(db_job, 'timezone_name') and db_job.timezone_name:
            # Get the timezone
            try:
                tz = get_zone(db_job.timezone_name)
                
                # Process next_run/start_time if it exists
                if job_model.next_run and isinstance(job_model.next_run, str):
                    # Parse the datetime string
                    try:
                        # If it already has timezone info, just ensure it's in the right format
                        if '+' in job_model.next_run or 'Z' in job_model.next_run:
                            dt = datetime.fromisoformat(job_model.next_run.replace('Z', '+00:00'))
                            # Convert to the configured timezone
                            dt = dt.astimezone(tz)
                            # Format with timezone info
                            job_model.next_run = dt.strftime(_ISO_DATETIME_FORMAT)
                    except Exception as e:
                        logger.warning(f"Error processing next_run timezone: {e}")
                        
                # Same for start_time
                if job_model.start_time and isinstance(job_model.start_time, str):
                    try:
                        if '+' in job_model.start_time or 'Z' in job_model.start_time:
                            dt = datetime.fromisoformat(job_model.start_time.replace('Z', '+00:00'))
                            dt = dt.astimezone(tz)
                            job_model.start_time = dt.strftime(_ISO_DATETIME_FORMAT)
                    except Exception as e:
                        logger.warning(f"Error processing start_time timezone: {e}")
            except Exception as e:
                logger.warning(f"Error applying timezone to job: {e}")
                
        return job_model
    
    def get_jobs(
        self, 
        skip: int = 0, 
        limit: int = 100, 
        task_type: Optional[TaskType] = None,
        enabled: Optional[bool] = None
    ) -> Tuple[List[Job], int]:
        """
        Get a list of jobs with optional filtering
        
        Args:
            skip: Number of records to skip (for pagination)
            limit: Maximum number of records to return
            task_type: Filter by task type
            enabled: Filter by enabled status
            
        Returns:
            Tuple of (list of jobs, total count)
        """
        query = self.db.query(ScheduledJob)
        
        # Apply filters if provided
        filters = []
        if task_type is not None:
            filters.append(ScheduledJob.task_type == task_type)
        if enabled is not None:
            filters.append(ScheduledJob.enabled == enabled)
            
        if filters:
            query = query.filter(and_(*filters))
            
        # Get total count before pagination
        total = query.count()
        
        # Apply pagination
        jobs = query.offset(skip).limit(limit).all()

        events_by_job = self._load_chained_events_by_job(jobs)

        # Resolve the configured timezone once per request (avoids per-job lookups)
        tz_name = self._get_configured_timezone()
        try:
            tz = get_zone(tz_name)
        except Exception:
            tz = timezone.utc
        now = datetime.now(tz)

        # Request-scoped caches keyed by cron expression (many jobs share expressions)
        schedule_days_cache: Dict[str, List[str]] = {}
        next_run_cache: Dict[Tuple[str, bool], Optional[datetime]] = {}

        # Convert to Pydantic models with timezone handling
        job_responses = []
        backfilled = False
        for job in jobs:
            job_model = Job.from_orm(job)

            cron = job.cron_expression
            # schedule_days: compute once per unique cron expression
            if cron not in schedule_days_cache:
                schedule_days_cache[cron] = self._extract_days_from_cron(cron)
            job_model.schedule_days = schedule_days_cache[cron]

            if self._backfill_next_run(job, job_model, tz, now, next_run_cache):
                backfilled = True

            job_model.chained_events = _rows_to_chained_responses(events_by_job.get(job.id, []))
            job_responses.append(job_model)

        # Persist any lazily backfilled next_run values in a single commit
        if backfilled:
            try:
                self.db.commit()
            except Exception as e:
                logger.warning(f"Failed to backfill next_run values: {e}")
                self.db.rollback()

        return job_responses, total

    def _load_chained_events_by_job(self, jobs: List[ScheduledJob]) -> Dict[int, list]:
        """Batch-load chained events for all jobs in a single query (avoids N+1)."""
        job_ids = [job.id for job in jobs]
        if not job_ids:
            return {}
        all_events = (
            self.db.query(ChainedJobEvent)
            .filter(ChainedJobEvent.parent_job_id.in_(job_ids))
            .order_by(ChainedJobEvent.parent_job_id, ChainedJobEvent.position)
            .all()
        )
        events_by_job: Dict[int, list] = {}
        for row in all_events:
            events_by_job.setdefault(row.parent_job_id, []).append(row)
        return events_by_job

    def _backfill_next_run(
        self,
        job: ScheduledJob,
        job_model: Job,
        tz: tzinfo,
        now: datetime,
        next_run_cache: Dict[Tuple[str, bool], Optional[datetime]],
    ) -> bool:
        """
        Prefer the persisted DB next_run; only compute (and backfill) legacy rows where it
        was never stored. Returns True when the job row was modified.
        """
        cron = job.cron_expression
        if job.next_run is not None or not cron:
            return False
        cache_key = (cron, job.day_or is not False)
        if cache_key not in next_run_cache:
            next_run_cache[cache_key] = self._compute_next_run(cron, tz, now, cache_key[1])
        computed = next_run_cache[cache_key]
        if computed is None:
            return False
        job_model.next_run = computed
        job.next_run = computed  # backfill so future reads are cheap
        return True

    def _compute_next_run(
        self,
        cron_expression: str,
        tz: tzinfo,
        now: datetime,
        day_or: bool = True,
    ) -> Optional[datetime]:
        """Compute the next run datetime for a cron expression in the given timezone."""
        try:
            return next_cron_fire(cron_expression, now, tz, day_or=day_or)
        except Exception as e:
            logger.warning(f"Failed to compute next_run for '{cron_expression}': {e}")
            return None

    def get_job_by_id(self, job_id: int) -> Job:
        """
        Get a job by its ID
        """
        job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        job_model = Job.from_orm(job)
        job_model = self._apply_timezone_to_job(job_model, job)
        job_model.chained_events = _load_chained_events(self.db, job_id)
        return job_model

    def get_job(self, job_id: int) -> Job:
        """
        Alias for get_job_by_id for compatibility with API router
        
        Args:
            job_id: The job ID to retrieve
            
        Returns:
            The job if found
            
        Raises:
            HTTPException: If job not found
        """
        return self.get_job_by_id(job_id)

    def _ensure_cron_expression_from_schedule(self, job_data: JobCreate) -> None:
        """Ensure job_data.cron_expression is set, converting from schedule if needed."""
        if job_data.cron_expression:
            return
        if not job_data.schedule:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="A cron expression or schedule is required for job creation"
            )
        try:
            logger.info(f"Schedule data received: {job_data.schedule}")
            schedule_dict = job_data.schedule.dict()
            minute = schedule_dict.get('minute')
            hour = schedule_dict.get('hour')
            days_of_week = schedule_dict.get('days_of_week', [])
            logger.info(f"Schedule components: hour={hour}, minute={minute}, days={days_of_week}")
            cron_expression = _build_cron_from_schedule_parts(minute, hour, days_of_week)
            job_data.cron_expression = cron_expression
            logger.info(f"Generated cron expression from schedule: {job_data.cron_expression}")
        except HTTPException:
            raise
        except Exception as e:
            logger.exception("Failed to convert schedule to cron expression")
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Failed to convert schedule to cron expression: {str(e)}"
            )

    def _calculate_next_run_times(self, cron_expression: str, day_or: bool = True, timezone_name: Optional[str] = None):
        """Return (next_run_time_str, next_run_dt) or (None, None) on failure."""
        if not cron_expression:
            return None, None
        try:
            current_timezone = timezone_name or self._get_configured_timezone()
            tz = get_zone(current_timezone)
            logger.info(f"Using timezone for calculation: {current_timezone}")
            next_run_datetime = next_cron_fire(cron_expression, datetime.now(tz), tz, day_or=day_or)
            next_run_time = next_run_datetime.strftime(_ISO_DATETIME_FORMAT)
            logger.info(f"Calculated next run time: {next_run_time} in timezone {current_timezone}")
            return next_run_time, next_run_datetime
        except Exception:
            logger.exception("Error calculating next run time")
            return None, None

    def _validate_group_task_type(self, task_type, group_ids) -> None:
        if task_type not in _GROUP_TASK_TYPES and task_type not in _AUDIT_GROUP_TASK_TYPES:
            return
        if not group_ids or len(group_ids) == 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Task type {task_type} requires group_ids to be provided"
            )
        logger.info(f"Creating group job with {len(group_ids)} groups: {group_ids}")

    def _persist_new_chained_events(self, db_job: ScheduledJob, chained_events) -> None:
        if not chained_events:
            return
        for pos, ce in enumerate(chained_events):
            self.db.add(_chained_event_orm(db_job.id, pos, ce))
        self.db.commit()
        created_events = (
            self.db.query(ChainedJobEvent)
            .filter(ChainedJobEvent.parent_job_id == db_job.id)
            .order_by(ChainedJobEvent.position)
            .all()
        )
        from gluesync_scheduler.services.chain_execution_service import chain_execution_service
        chain_execution_service.sync_register_webhooks_for_events(created_events, db_job)

    def _schedule_new_job(self, db_job: ScheduledJob) -> None:
        """Schedule a freshly stored job; delete the row again if scheduling fails."""
        try:
            job_id = self.scheduler_service.create_job(db_job)
        except Exception as sched_error:
            # Do not leave an enabled row that was never scheduled behind.
            self.db.delete(db_job)
            self.db.commit()
            if isinstance(sched_error.__cause__, ValueError):
                raise ValueError(str(sched_error.__cause__)) from sched_error
            raise
        db_job.command = f"Scheduled job ID: {job_id}"
        self._store_next_run_of_scheduler(db_job)
        self.db.commit()
        self.db.refresh(db_job)

    def create_job(self, job_data: JobCreate) -> Job:
        """
        Create a new scheduled job
        
        Args:
            job_data: The job data to create
            
        Returns:
            The created job
            
        Raises:
            HTTPException: If there's an error creating the job
        """
        try:
            self._ensure_cron_expression_from_schedule(job_data)
            job_timezone = job_data.timezone_name or self._get_configured_timezone()
            next_run_time, next_run_dt = self._calculate_next_run_times(
                job_data.cron_expression, job_data.day_or, job_timezone,
            )
            if next_run_dt is None:
                # Rejected before anything is stored (sandbox finding failed-create-leaves-job-row).
                raise ValueError(f"Invalid cron expression: '{job_data.cron_expression}'")
            is_cron_expression = bool(job_data.cron_expression and not job_data.schedule)

            self._validate_group_task_type(job_data.task_type, job_data.group_ids)
            _validate_query_studio_chain(
                job_data.task_type, job_data.agent_id, job_data.query_sql,
                job_data.saved_query_id, job_data.chained_events,
            )
            _validate_ai_agent_run_chain(job_data)
            _validate_entity_validation_chain(job_data.task_type, job_data.entity_ids, job_data.chained_events)
            require_visualize_refresh_fields(job_data.task_type, job_data.viz_id)
            if job_data.chained_events:
                for ce in job_data.chained_events:
                    require_visualize_refresh_fields(ce.task_type, ce.viz_id)

            db_job = ScheduledJob(
                name=job_data.name,
                description=job_data.description,
                task_type=job_data.task_type,
                cron_expression=job_data.cron_expression,
                pipeline_id=job_data.pipeline_id,
                entity_ids=json.dumps(job_data.entity_ids) if job_data.entity_ids else None,
                group_ids=json.dumps(job_data.group_ids) if job_data.group_ids else None,
                with_snapshot=job_data.with_snapshot,
                snapshot_write_method=job_data.snapshot_write_method,
                agent_id=job_data.agent_id,
                query_sql=job_data.query_sql,
                saved_query_id=job_data.saved_query_id,
                query_read_only=query_read_only_of(job_data),
                enabled=job_data.enabled,
                created_at=datetime.now(timezone.utc),
                updated_at=datetime.now(timezone.utc),
                command="pending",
                start_time=next_run_time,
                next_run=next_run_dt,
                timezone_name=job_timezone,
                is_cron_expression=is_cron_expression,
                day_or=job_data.day_or,
                **ai_agent_run_orm_kwargs(job_data),
                **entity_validation_orm_kwargs(job_data),
                **visualize_refresh_orm_kwargs(job_data),
                **audit_purge_orm_kwargs(job_data),
            )

            db_job.cron_job_identifier = f"gluesync_job_{uuid.uuid4().hex[:8]}"
            with job_changes:
                self.db.add(db_job)
                self.db.commit()
                self.db.refresh(db_job)

                if db_job.enabled:
                    self._schedule_new_job(db_job)

            # Not under job_changes: it registers webhooks in Core Hub
            self._persist_new_chained_events(db_job, job_data.chained_events)

            result = Job.from_orm(db_job)
            result.chained_events = _load_chained_events(self.db, db_job.id)
            return result

        except HTTPException:
            self.db.rollback()
            raise
        except ValueError as e:
            self.db.rollback()
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
        except Exception as e:
            self.db.rollback()
            logger.exception("Error creating job")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error creating job: {str(e)}"
            )

    def _normalize_update_json_fields(self, update_data: dict) -> None:
        for key in ("entity_ids", "group_ids", "agent_input", "payload_allow_list", "visualize_parameters"):
            _store_optional_json(update_data, key)
        if "snapshot_write_method" in update_data and update_data["snapshot_write_method"] is None:
            update_data["snapshot_write_method"] = 'UPSERT'
        if update_data.get("day_or", True) is None:
            del update_data["day_or"]
        if VALIDATION_MODE in update_data and update_data[VALIDATION_MODE] is None:
            update_data[VALIDATION_MODE] = VALIDATION_MODE_FULL

    def _validate_group_ids_for_update(self, final_task_type, final_group_ids) -> None:
        if final_task_type not in _GROUP_TASK_TYPES and final_task_type not in _AUDIT_GROUP_TASK_TYPES:
            return
        if isinstance(final_group_ids, str) and final_group_ids:
            try:
                parsed_group_ids = json.loads(final_group_ids)
                if not parsed_group_ids or len(parsed_group_ids) == 0:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Task type {final_task_type} requires group_ids to be provided"
                    )
            except json.JSONDecodeError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Invalid group_ids format - must be valid JSON array"
                )
        elif not final_group_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Task type {final_task_type} requires group_ids to be provided"
            )

    def _extract_schedule_parts(self, schedule):
        """Return (minute, hour, days_of_week) from a ScheduleConfig or dict."""
        if isinstance(schedule, dict):
            try:
                schedule_obj = ScheduleConfig(**schedule)
                return schedule_obj.minute, schedule_obj.hour, schedule_obj.days_of_week
            except Exception as e:
                logger.error(f"Error converting schedule dict to ScheduleConfig: {e}")
                minute = schedule.get('minute', 0) if 'minute' in schedule else 0
                hour = schedule.get('hour', 0) if 'hour' in schedule else 0
                days_of_week = schedule.get('days_of_week', []) if 'days_of_week' in schedule else []
                return minute, hour, days_of_week
        return schedule.minute, schedule.hour, schedule.days_of_week

    def _cron_dow_to_day_names(self, dow_string: str) -> list:
        return [_REVERSE_DOW_MAP[part] for part in dow_string.split(',') if part in _REVERSE_DOW_MAP]

    def _append_missing_dow_values(self, missing_days, dow_values) -> str:
        logger.error(f"Days missing in cron expression: {missing_days}")
        for day in missing_days:
            if day in _DOW_MAP:
                dow_values.append(str(_DOW_MAP[day]))
        return ','.join(dow_values)

    def _validate_and_fix_cron_dow(self, days_of_week, dow_values, dow_string: str) -> str:
        """Validate DOW round-trip and append any missing days; return final dow_string."""
        for day in days_of_week:
            day_str = _day_to_str(day)
            if day_str in _DOW_MAP and str(_DOW_MAP[day_str]) not in dow_string:
                logger.error(f"Day validation failed: {day_str} should be in cron expression but isn't")

        test_days = self._cron_dow_to_day_names(dow_string)
        expected_days = [_day_to_str(day) for day in days_of_week]
        logger.info(f"Day validation - expected: {expected_days}, extracted: {test_days}")

        missing_days = [day for day in expected_days if day not in test_days]
        if missing_days:
            dow_string = self._append_missing_dow_values(missing_days, dow_values)
        return dow_string

    def _map_update_days_to_cron(self, days_of_week) -> tuple:
        """Map schedule days to cron DOW values; return (dow_values, dow_string)."""
        logger.info(f"Converting days of week: {days_of_week} to cron format")
        if not days_of_week:
            return ["*"], "*"
        dow_values = []
        for day in days_of_week:
            day_str = _day_to_str(day)
            if day_str in _DOW_MAP:
                dow_values.append(str(_DOW_MAP[day_str]))
                logger.info(f"Day {day_str} mapped to cron value {_DOW_MAP[day_str]}")
            else:
                logger.warning(f"Unknown day of week: {day}")
        return dow_values, ",".join(dow_values)

    def _convert_update_schedule(self, update_data: dict) -> None:
        """Convert update_data['schedule'] into cron_expression (mutates update_data)."""
        logger.info(f"Update includes schedule: {update_data['schedule']}")
        minute, hour, days_of_week = self._extract_schedule_parts(update_data['schedule'])
        if minute is None or hour is None:
            raise ValueError("Schedule must include both hour and minute")
        logger.info(f"Schedule components in update: hour={hour}, minute={minute}, days={days_of_week}")
        dow_values, dow_string = self._map_update_days_to_cron(days_of_week)
        cron_expression = f"{minute} {hour} * * {dow_string}"
        update_data["cron_expression"] = cron_expression
        update_data["is_cron_expression"] = False
        logger.info(f"Generated cron expression from update schedule: {cron_expression}")
        # Original behavior: validate/fix dow_string for logging; cron_expression
        # was already set above and is not rewritten after missing-day repairs.
        self._validate_and_fix_cron_dow(days_of_week, dow_values, dow_string)

    def _schedule_of(self, job: ScheduledJob) -> tuple:
        """What decides when the job fires, whatever the case, the order of the lists and the form of the weekdays.

        Any other change, day_or included, makes a new schedule, even when the job fires at the same times.
        """
        fields = (job.cron_expression or "").lower().split()
        cron_fields = [sorted(field.split(",")) for field in fields]
        # A cron that croniter cannot read (fri1) is compared as written: its day of the month is never OR-ed
        if len(fields) == 5 and croniter.is_valid(" ".join(fields)):
            try:
                cron_fields[4] = cron_weekdays(fields[4])
            except ValueError:
                logger.debug("Weekdays '%s' compared as written: they cannot be read", fields[4])
        return cron_fields, firing_timezone_name(job.timezone_name).lower(), job.day_or

    def _apply_schedule_to_update_data(self, update_data: dict) -> bool:
        """Convert schedule/cron fields in update_data. Returns whether cron was updated."""
        if "schedule" in update_data and update_data["schedule"]:
            try:
                self._convert_update_schedule(update_data)
                return True
            except Exception as e:
                logger.error(f"Failed to convert schedule to cron expression in update: {e}")
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Failed to convert schedule to cron expression: {str(e)}"
                )
        if "cron_expression" in update_data:
            update_data["is_cron_expression"] = True
            return True
        return "day_or" in update_data

    def _log_schedule_original_days(self, value) -> None:
        if isinstance(value, dict):
            days_of_week = value.get('days_of_week', [])
        else:
            days_of_week = value.days_of_week if hasattr(value, 'days_of_week') else []
        original_days = [_day_to_str(d) for d in days_of_week] if days_of_week else []
        logger.info(f"Setting schedule with original days: {original_days}")

    def _apply_update_fields_to_job(self, db_job: ScheduledJob, update_data: dict) -> None:
        for key, value in update_data.items():
            if key == "chained_events":
                continue
            if key == "schedule" and value is not None:
                self._log_schedule_original_days(value)
            setattr(db_job, key, value)
        db_job.updated_at = datetime.now(timezone.utc)

    def _store_next_run_of_scheduler(self, db_job: ScheduledJob) -> None:
        """Store when the scheduler fires the job, which croniter does not always tell (the day of month last).

        A next_run later than the real fire would hide a miss of that fire from the next start.
        """
        fire_time = self.scheduler_service.next_fire_time(db_job.id)
        if fire_time is not None:
            db_job.start_time = fire_time.strftime(_ISO_DATETIME_FORMAT)
            db_job.next_run = fire_time

    def _starts_from_now(self, db_job: ScheduledJob, was_enabled: bool, schedule_before: tuple) -> bool:
        """Whether the edit of a job makes its schedule start from now.

        An enabled job saved with the same schedule keeps its next_run, even one in the past: it is the
        evidence of a missed run until the job load has planned the replay. A disabled job has no miss to keep.
        """
        return (
            not (was_enabled and db_job.enabled)
            or db_job.next_run is None
            or self._schedule_of(db_job) != schedule_before
        )

    def _start_schedule_from_now(self, db_job: ScheduledJob, was_enabled: bool) -> None:
        """Forget every fire that was due until now: next_run and missed_run_at are what a start replays.
        A run that took place, and is to be sent again after an older replay, does not depend on the schedule."""
        if not (db_job.missed_run_succeeded and was_enabled and db_job.enabled):
            db_job.forget_missed_run()
        db_job.next_run = None  # not the old fire when croniter cannot read the cron
        self._recalculate_job_next_run(db_job)

    def _action_of(self, job, chained_events: Optional[list] = None) -> list:
        """What the job does, to compare; job is one, or a row with its columns. Without chained_events, the stored
        ones count."""
        if chained_events is None:
            chained_events = self.db.query(ChainedJobEvent).filter(
                ChainedJobEvent.parent_job_id == job.id).order_by(ChainedJobEvent.position)
        return [[_comparable(name, getattr(action, name, None)) for name in _ACTION_COLUMNS]
                for action in (job, *chained_events)]

    def action_hash(self, job: ScheduledJob) -> str:
        """What the job does, to store and compare without the text of its queries and prompts."""
        return hashlib.sha256(json.dumps(self._action_of(job), default=str).encode()).hexdigest()

    def _forget_run_of_another_action(self, db_job: ScheduledJob, action_before: list,
                                      job_data: Optional[JobUpdate] = None) -> None:
        """An edited job that does something else now, which is not due, is not sent again after an older replay.
        job_data has the chained events that are not stored yet, if any.

        In the database, not through the job read before: a run that ends during the edit notes itself there."""
        chained_events = None
        if job_data is not None and "chained_events" in job_data.dict(exclude_unset=True):
            chained_events = [
                _chained_event_orm(db_job.id, pos, event) for pos, event in enumerate(job_data.chained_events or ())]
        if self._action_of(db_job, chained_events) == action_before:
            return
        self.db.query(ScheduledJob).filter(
            ScheduledJob.id == db_job.id, ScheduledJob.missed_run_succeeded.is_(True),
        ).update(NO_MISSED_RUN, synchronize_session=False)

    def _recalculate_job_next_run(self, db_job: ScheduledJob) -> None:
        if not db_job.cron_expression:
            return
        try:
            current_timezone = firing_timezone_name(db_job.timezone_name)
            tz = get_zone(current_timezone)
            logger.info(f"Using timezone for calculation: {current_timezone}")
            next_run_datetime = next_cron_fire(
                db_job.cron_expression, datetime.now(tz), tz, day_or=db_job.day_or is not False,
            )
            weekday_name = next_run_datetime.strftime("%A").lower()
            logger.info(f"Next run calculated for: {next_run_datetime}, which is a {weekday_name}")
            db_job.start_time = next_run_datetime.strftime(_ISO_DATETIME_FORMAT)
            db_job.next_run = next_run_datetime
            logger.info(
                "Recalculated next run time for job %s: %s in timezone %s",
                db_job.id, db_job.start_time, current_timezone,
            )
        except Exception:
            logger.exception("Error recalculating next run time of job %s", db_job.id)

    def _sync_scheduler_after_job_update(self, db_job: ScheduledJob, from_now: bool) -> None:
        if db_job.enabled:
            if from_now:
                scheduled_id = self.scheduler_service.update_job(db_job)
                self._store_next_run_of_scheduler(db_job)
            else:
                scheduled_id = self.scheduler_service.keep_job(db_job)
            db_job.command = f"Scheduled job ID: {scheduled_id}"
            self.db.commit()
            self.db.refresh(db_job)
            return
        self.scheduler_service.remove_job(db_job.id)
        if db_job.command is None:
            db_job.command = "disabled"
            self.db.commit()
            self.db.refresh(db_job)

    def _replace_chained_events(self, db_job: ScheduledJob, chained_events) -> None:
        chain = self.db.query(ChainedJobEvent).filter(ChainedJobEvent.parent_job_id == db_job.id)
        old_event_ids = {event.id for event in chain.all()}
        chain.delete()
        self.db.commit()
        for pos, ce in enumerate(chained_events or []):
            self.db.add(_chained_event_orm(db_job.id, pos, ce))
        self.db.commit()
        self._refresh_chain_webhooks(db_job, old_event_ids)

    def _refresh_chain_webhooks(self, db_job: ScheduledJob, old_event_ids: Optional[set] = None) -> None:
        """After an edit; ``old_event_ids`` when it replaced the chain."""
        events = self.db.query(ChainedJobEvent).filter(ChainedJobEvent.parent_job_id == db_job.id).all()
        if old_event_ids is None:
            old_event_ids = {event.id for event in events}
        from gluesync_scheduler.services.chain_execution_service import chain_execution_service
        chain_execution_service.sync_refresh_webhooks_for_events(events, db_job, old_event_ids)

    def _pop_update_timezone(self, update_data: dict):
        """Take timezone_name out of the update: (given, timezone to use, or None).

        An explicit null resets the job to the global timezone setting.
        """
        if "timezone_name" not in update_data:
            return False, None
        return True, update_data.pop("timezone_name") or self._get_configured_timezone()

    def _update_and_schedule(self, job_id: int, job_data: JobUpdate) -> Tuple[ScheduledJob, bool, list]:
        """
        Store the update and bring the scheduler in line with it; the caller holds job_changes.

        Returns the job, whether its task type or pipeline changed (the webhooks of its chain follow them), and
        what it did before.
        """
        db_job = self.db.query(ScheduledJob).populate_existing().filter(ScheduledJob.id == job_id).first()
        if not db_job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )

        update_data = job_data.dict(exclude_unset=True)
        self._normalize_update_json_fields(update_data)

        final_task_type = update_data.get("task_type", db_job.task_type)
        final_group_ids = update_data.get("group_ids", db_job.group_ids)
        self._validate_group_ids_for_update(final_task_type, final_group_ids)

        final_agent_id = update_data.get(QUERY_STUDIO_AGENT_ID, db_job.agent_id)
        final_query_sql = update_data.get(QUERY_STUDIO_SQL, db_job.query_sql)
        final_saved_query_id = update_data.get(QUERY_STUDIO_SAVED_ID, db_job.saved_query_id)
        _validate_query_studio_chain(
            final_task_type, final_agent_id, final_query_sql,
            final_saved_query_id, job_data.chained_events,
        )
        require_ai_agent_run_fields(
            final_task_type,
            update_data.get("agent_alias", db_job.agent_alias),
            update_data.get("prompt_template", db_job.prompt_template),
            update_data.get("payload_allow_list", db_job.payload_allow_list),
            update_data.get("agent_input", db_job.agent_input),
            update_data.get("idempotency_key", db_job.idempotency_key),
        )
        if job_data.chained_events:
            for ce in job_data.chained_events:
                require_ai_agent_run_fields(
                    ce.task_type,
                    getattr(ce, "agent_alias", None),
                    getattr(ce, "prompt_template", None),
                    getattr(ce, "payload_allow_list", None),
                    getattr(ce, "agent_input", None),
                    getattr(ce, "idempotency_key", None),
                )
        _validate_entity_validation_chain(
            final_task_type,
            update_data.get("entity_ids", db_job.entity_ids),
            job_data.chained_events,
        )
        require_validation_mode_reconcile(
            final_task_type,
            update_data.get(VALIDATION_MODE, validation_mode_of(db_job)),
            update_data.get(VALIDATION_RECONCILE, db_job.validation_reconcile),
        )
        require_visualize_refresh_fields(
            final_task_type, update_data.get("viz_id", db_job.viz_id),
        )
        if job_data.chained_events:
            for ce in job_data.chained_events:
                require_visualize_refresh_fields(ce.task_type, ce.viz_id)

        timezone_given, new_timezone = self._pop_update_timezone(update_data)

        schedule_before = self._schedule_of(db_job)
        was_enabled = db_job.enabled
        step_before = (db_job.task_type, db_job.pipeline_id)
        action_before = self._action_of(db_job)
        cron_updated = self._apply_schedule_to_update_data(update_data)
        self._apply_update_fields_to_job(db_job, update_data)

        if cron_updated or timezone_given:
            # Without an explicit timezone_name a schedule change adopts the
            # global timezone setting (behaviour before per-job timezones).
            db_job.timezone_name = new_timezone or self._get_configured_timezone()

        from_now = self._starts_from_now(db_job, was_enabled, schedule_before)
        if from_now:
            self._start_schedule_from_now(db_job, was_enabled)

        self._forget_run_of_another_action(db_job, action_before, job_data)
        self.db.commit()
        self.db.refresh(db_job)
        self._sync_scheduler_after_job_update(db_job, from_now)
        return db_job, (db_job.task_type, db_job.pipeline_id) != step_before, action_before

    def update_job(self, job_id: int, job_data: JobUpdate) -> Job:
        """
        Update an existing job
        
        Args:
            job_id: The ID of the job to update
            job_data: The job data to update
            
        Returns:
            The updated job
            
        Raises:
            HTTPException: If job not found or error updating
        """
        try:
            with job_changes:
                db_job, step_changed, action_before = self._update_and_schedule(job_id, job_data)

            # Not under job_changes: it changes webhooks in Core Hub
            if "chained_events" in job_data.dict(exclude_unset=True):
                self._replace_chained_events(db_job, job_data.chained_events)
                # Again: a run that ended before the new chained events were stored may have been noted since
                with job_changes:
                    self._forget_run_of_another_action(db_job, action_before)
                    self.db.commit()
            elif step_changed:
                self._refresh_chain_webhooks(db_job)

            result = Job.from_orm(db_job)
            result.chained_events = _load_chained_events(self.db, db_job.id)
            return result

        except HTTPException:
            self.db.rollback()
            raise
        except ValueError as e:
            self.db.rollback()
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
        except Exception as e:
            self.db.rollback()
            logger.exception("Error updating job")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error updating job: {str(e)}"
            )

    def toggle_job_status(self, job_id: int, enabled: bool) -> Job:
        """
        Enable or disable a job
        
        Args:
            job_id: The ID of the job to update
            enabled: True to enable, False to disable
            
        Returns:
            The updated job
            
        Raises:
            HTTPException: If job not found or error updating
        """
        with job_changes:
            return self._set_enabled(job_id, enabled)

    def _set_enabled(self, job_id: int, enabled: bool) -> Job:
        job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        try:
            # Update the job status
            was_enabled = job.enabled
            job.enabled = enabled
            
            # If enabling, create the cron job
            if enabled:
                # Log detailed cron expression to help with debugging
                logger.info(f"Enabling job {job_id} with cron expression: {job.cron_expression}")
                if hasattr(job, 'timezone_name') and job.timezone_name:
                    logger.info(f"Job timezone: {job.timezone_name}")
                
                if was_enabled:
                    scheduler_job_id = self.scheduler_service.keep_job(job)
                else:
                    self._start_schedule_from_now(job, was_enabled)  # else a start could replay a fire of the disabled period
                    scheduler_job_id = self.scheduler_service.create_job(job)
                    self._store_next_run_of_scheduler(job)
                job.command = f"Scheduled job ID: {scheduler_job_id}"
                logger.info(f"Job enabled with scheduler ID: {scheduler_job_id}")
            # If disabling, delete the scheduled job
            else:
                logger.info(f"Disabling job {job_id}")
                self.scheduler_service.remove_job(job.id)
                job.forget_missed_run()  # else enabling it much later would replay the old miss
                # Ensure command is not NULL when disabling
                if not job.command:
                    job.command = "disabled"
            
            job.updated_at = datetime.utcnow()
            self.db.commit()
            self.db.refresh(job)
            
            return Job.from_orm(job)
        except Exception as e:
            self.db.rollback()
            logger.error(f"Error updating job status: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error updating job status: {str(e)}"
            )

    def _drop_undone_replays(self, job: ScheduledJob, due: Optional[datetime], now: datetime) -> None:
        """Drop the waiting replays of the opposite task on the same target that were due before this run:
        the next start would undo it with them, and leave a pipeline in maintenance after its exit, say."""
        opposite = _OPPOSITE_OF.get(job.task_type)
        if opposite is None:
            return
        waits = ScheduledJob.missed_run_at < (due or now)
        loading = due is None and not catch_up_ended.is_set()
        if loading:
            waits = or_(waits, and_(ScheduledJob.enabled.is_(True), ScheduledJob.next_run < now))
        for waiting in self.db.query(ScheduledJob).filter(
            ScheduledJob.task_type == opposite, ScheduledJob.pipeline_id == job.pipeline_id, waits,
        ):
            if opposite not in _MAINTENANCE and self._targets(waiting) != self._targets(job):
                continue
            self._drop_undone_replay(waiting, job, loading, now)

    def drop_stops_before(self, job: ScheduledJob, due: datetime) -> None:
        """Drop what waits since before a killed run of the job and would stop what the run may have started again,
        since the run is not sent again after it. Not what stops more than that, nor what goes on with chained events
        that change a pipeline: they may start it again, or end a maintenance."""
        if job.task_type not in STATE_TASK_TYPES:
            return
        stopping = _STOPS if job.task_type in _SNAPSHOTS else _STOPS + _SNAPSHOTS  # a snapshot stops its target
        for waiting in self.db.query(ScheduledJob).filter(
            ScheduledJob.enabled.is_(True), ScheduledJob.task_type.in_(stopping),
            ScheduledJob.pipeline_id == job.pipeline_id,
            or_(ScheduledJob.missed_run_at < due, ScheduledJob.next_run < due),
        ):
            if change_of(job).covers(change_of(waiting)) and not chained_events_change_pipelines(self.db, waiting.id):
                self._drop_undone_replay(waiting, job, True, due)

    def _drop_undone_replay(self, waiting: ScheduledJob, job: ScheduledJob, loading: bool, now: datetime) -> None:
        """Drop what waits of a job, now that the opposite one has run: a miss, a run to send again, or both."""
        has_run = waiting.missed_run_succeeded
        missed_at = None if has_run else waiting.missed_run_at
        not_loaded = self._missed_since_the_last_start(waiting, now) if loading else None
        if not_loaded is not None:
            missed_at = not_loaded
            waiting.next_run = now  # the job load still finds a fire that came due during this run
        if missed_at is not None:
            logger.warning("Job %s '%s' is not replayed for its run due at %s: job %s '%s' has begun since",
                           waiting.id, waiting.name, missed_at, job.id, job.name)
            run_events.report_missed(run_events.context_for_job(waiting), missed_at, None, False)
        if not has_run:
            waiting.forget_missed_run()
        elif not chained_events_change_pipelines(self.db, waiting.id):
            logger.info("Job %s '%s' is not sent again: job %s '%s' has begun since",
                        waiting.id, waiting.name, job.id, job.name)
            waiting.forget_missed_run()
        # else the opposite job did not undo its chained events: both are sent again, in this order

    def _missed_since_the_last_start(self, waiting: ScheduledJob, now: datetime) -> Optional[datetime]:
        """The fire time that a job, which the job load has not reached yet, has missed. That of a job that fires now
        stays due until its run has ended."""
        if waiting.id in {run.job_id for run in job_runs_in_progress()}:
            return None
        return self.scheduler_service.missed_fire(waiting, now)

    def _waiting_replay_undoes(self, job_id: int, now: datetime, later_than: Optional[datetime]) -> bool:
        """Whether a missed run of another job still waits for its replay, which may undo what this job did.
        With later_than, only one due after it counts."""
        changes = changes_of(self.db, job_id)
        if changes == set():
            return False
        loading = not catch_up_ended.is_set()
        waits = ScheduledJob.missed_run_at < now
        if loading:
            waits = or_(waits, ScheduledJob.next_run < now)
        for other in self.db.query(ScheduledJob).filter(
            ScheduledJob.id != job_id, ScheduledJob.enabled.is_(True), waits,
        ):
            waiting = [other.missed_run_at, self._missed_since_the_last_start(other, now) if loading else None]
            due = max((as_utc(fire) for fire in waiting if fire is not None), default=None)
            if due is None or (later_than is not None and due <= as_utc(later_than)):
                continue
            if may_be_undone(changes, changes_of(self.db, other.id)):
                return True
        return False

    def _run_by_hand_settles(self, job_id: int, now: datetime, run: JobRun, stored) -> bool:
        """Whether a run by hand that succeeded takes the place of what is stored as the missed run of its job."""
        if not stored.enabled or (stored.missed_run_at is not None and as_utc(stored.missed_run_at) > now):
            return False
        return self._action_of(stored) == run.action and self._waiting_replay_undoes(job_id, now, stored.missed_run_at)

    def _settle_missed_run(self, job_id: int, success: bool, manual: bool, due: Optional[datetime],
                           now: datetime, run: JobRun) -> None:
        """In the commit of the outcome, clear the missed run that this run stands for. A replay always does; a
        scheduled run when it succeeds; a run by hand only when a later replay waits that may undo it.
        Else the next start could replay an older enter and not the exit that follows it.

        When a waiting replay may undo this run, missed_run_at notes it instead, to send it again after that one. A
        run by hand leaves this to the missed run of its own job, if there is one and it is replayed later. Not when
        the job was edited during the run to do something else: that is not due."""
        self.db.flush()  # the replays just dropped
        missed_run = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id)
        again = False
        if due is not None:
            # Not a later run of the job, noted during this replay to be sent again
            missed_run = missed_run.filter(ScheduledJob.missed_run_at <= due)
        else:
            if not success:
                return
            # Not through the job read before the run: the job load may have stored the miss since
            stored = self.db.query(
                ScheduledJob.id, ScheduledJob.missed_run_at, ScheduledJob.missed_run_succeeded, ScheduledJob.enabled,
                *(getattr(ScheduledJob, name) for name in _ACTION_COLUMNS),
            ).filter(ScheduledJob.id == job_id).first()
            if stored is None or (manual and not self._run_by_hand_settles(job_id, now, run, stored)):
                return
            if stored.missed_run_succeeded and as_utc(stored.missed_run_at) > now:
                return  # the note of a run by hand that began after this one
            again = self._action_of(stored) == run.action and self._waiting_replay_undoes(job_id, now, None)
        note = {"missed_run_at": now, "missed_run_succeeded": True} if again else {}
        missed_run.update({**NO_MISSED_RUN, **note}, synchronize_session=False)

    def _keep_missed_run(self, job: ScheduledJob, started: datetime) -> None:
        """In the commit of a run by hand or of a scheduled run that failed: store in missed_run_at a miss that the
        job load has not planned yet. Until then only next_run tells it, and the last_run of this run hides it.
        The caller holds job_changes until the commit."""
        # Not through the job read before the run, for the same reason as in _settle_missed_run
        stored = self.db.query(
            ScheduledJob.enabled, ScheduledJob.next_run, ScheduledJob.last_run,
        ).filter(ScheduledJob.id == job.id).first()
        if stored is None or not stored.enabled or stored.next_run is None or as_utc(stored.next_run) > started:
            return
        try:
            missed = self.scheduler_service.miss_to_keep(job, started, stored.next_run, stored.last_run)
        except Exception:
            logger.exception("Could not work out the missed run of job %s", job.id)  # its cron cannot be read
            return
        if missed is None:
            return
        # Not when the job runner, a process that does not know job_changes, has run the job since the read
        self.db.query(ScheduledJob).filter(
            ScheduledJob.id == job.id,
            ScheduledJob.last_run.is_not_distinct_from(stored.last_run),
        ).update({**NO_MISSED_RUN, "missed_run_at": missed}, synchronize_session=False)

    def _targets(self, job: ScheduledJob) -> List[set]:
        return [set(ids or ()) for ids in self._parse_job_entity_and_group_ids(job)]

    def run_job(self, job_id: int, manual: bool = False, due: Optional[datetime] = None) -> dict:
        """
        Run a job immediately
        
        Args:
            job_id: The ID of the job to run
            manual: True when the run comes from ``POST /api/jobs/{id}/run``
                rather than the schedule (reported to Core Hub by corehub_backup)
            due: The fire time of a missed run that is replayed, None for any other run
            
        Returns:
            A dictionary with execution results
            
        Raises:
            HTTPException: If job not found or error running job
            RunLeftToNextStart: If Chronos is stopping and the scheduled run could not start
        """
        with track_job_run(job_id) as run:
            return self._run_tracked_job(job_id, manual, due, run)

    def _run_tracked_job(self, job_id: int, manual: bool, due: Optional[datetime], run: JobRun) -> dict:
        # Get the job from the database
        job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        ctx = run_events.context_for_job_run(job, manual)
        with run_context.use(ctx):
            return self._run_reported_job(job, manual, ctx, due, run)

    def _run_reported_job(self, job: ScheduledJob, manual: bool, ctx, due: Optional[datetime], run: JobRun) -> dict:
        """Run the job as run ctx, reporting it to Core Hub (GS-1495); reporting never changes the result."""
        timer = run_events.RunTimer()
        if ctx.catch_up_due_at is not None:
            run_events.report_missed(ctx, ctx.catch_up_due_at, datetime.now(timezone.utc), True)
        run_events.report_started(ctx)
        try:
            result = self._run_loaded_job(
                job, run, manual, due,
                on_chain_done=lambda chain, error: run_events.report_chain_finished(ctx, timer, chain, error),
            )
        except RunLeftToNextStart as e:
            # Already reported started. The next start reports the replay as a run of its own
            run_events.report_finished(ctx, False, timer.elapsed_ms(), str(e), may_still_apply=False)
            raise
        except HTTPException as e:
            run_events.report_finished(ctx, False, timer.elapsed_ms(), str(e.detail))
            raise
        if result.get("success"):
            # The chained events run in the background as part of this run: the chain thread reports its end
            return result
        from gluesync_scheduler.core.play_pause import recent_core_hub_failure
        reason, status_code = recent_core_hub_failure(job.pipeline_id, timer.wall)
        run_events.report_finished(ctx, False, timer.elapsed_ms(), result.get("message"), reason, status_code)
        return result

    def _run_loaded_job(self, job: ScheduledJob, run: JobRun, manual: bool, due: Optional[datetime],
                        on_chain_done=None) -> dict:
        """Run a job read from the database and record its outcome on it."""
        job_id = run.job_id
        # Log complete job details from database for debugging
        logger.info("=== JOB EXECUTION DEBUG FOR JOB %s ===", job_id)
        logger.info("Job name: %s", job.name)
        logger.info("Task type: %s", job.task_type)
        logger.info("Pipeline ID: %s", job.pipeline_id)
        logger.info("Entity IDs (raw): %r", job.entity_ids)
        logger.info("Group IDs (raw): %r", job.group_ids)
        logger.info("With snapshot: %s", job.with_snapshot)
        logger.info("Snapshot write method: %s", getattr(job, "snapshot_write_method", "N/A"))
        logger.info("=== END JOB DEBUG ===")
        
        # Check for group task types without group_ids
        if job.task_type in [TaskType.GROUP_START, TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT]:
            if job.group_ids in (None, '', 'null', '[]'):
                error_msg = f"Job {job_id} is configured as {job.task_type} but has no group_ids. Raw value: {repr(job.group_ids)}"
                logger.error("%s", error_msg)
                chronos_metrics.record_job_run(job.task_type, manual, chronos_metrics.OUTCOME_FAILURE, 0.0)
                return {
                    "success": False,
                    "message": error_msg,
                    "job_id": job_id,
                    "task_type": str(job.task_type),
                    "group_ids_raw": job.group_ids
                }
        
        begun = None
        try:
            # Update last run time
            now = datetime.now(timezone.utc)
            # A run by hand is never replayed. The commit comes before last_run, which only the outcome stores
            if not manual and not killed_runs.may_repeat(job):
                begun = killed_runs.note_begun(self.db, job_id, now, due, self.action_hash(job))
            job.last_run = now
            
            # Log job execution
            logger.info("Running job %s: %s", job_id, job.name)
            
            # Execute the job logic
            run.action = self._action_of(job)
            started = time.time()
            success, message = self._execute_and_measure(job, manual, now)
            if not success:
                message = _with_core_hub_reason(message, job.pipeline_id, started)
            
            with job_changes:  # else an edit or the job load that has read the job misses what is stored here
                self._apply_job_outcome(job, job_id, success, message, now, due)
                if due is None and (manual or not success):
                    self._keep_missed_run(job, now)
                self._settle_missed_run(job_id, success, manual, due, now, run)
                killed_runs.forget_begun(self.db, job_id, begun)
                self.db.commit()

            if success:
                self._start_chain_thread(job_id, on_chain_done)

            # Return an extremely minimal response structure to avoid any possible recursion
            # Only use primitive types (strings, numbers, booleans)
            return {
                "success": success,
                "message": message,
                "job_id": job_id,
                "chain_started": success,
                "chain_status": "running" if success else "not_started",
                "timestamp": str(datetime.now(timezone.utc))
            }
        except RunLeftToNextStart:
            self.db.rollback()  # last_run too: it would tell the next start that the job ran
            killed_runs.forget_not_sent(self.db, job_id, begun)
            raise
        except Exception as e:
            self.db.rollback()
            killed_runs.note_ended(begun)
            logger.exception("Error running job")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error running job: {str(e)}"
            )
    
    def _apply_job_outcome(self, job: ScheduledJob, job_id: int, success: bool, message: str, now: datetime,
                           due: Optional[datetime]) -> None:
        """Record the outcome of a run on the job (not yet committed); due is the fire time of a replay, else None."""
        if success:
            job.last_successful_run = now
            job.last_error_message = None
            job.last_run_error_time = None
            self._drop_undone_replays(job, due, now)
            logger.info("Job %s executed successfully: %s", job_id, message)
        else:
            job.last_error_message = message
            job.last_run_error_time = now
            logger.error("Job %s execution failed: %s", job_id, message)

    @staticmethod
    def _start_chain_thread(job_id: int, on_done=None) -> None:
        """Fire the chained events of job_id in the background, as part of the same run (GS-1495).

        on_done(chain_result, error) is called once the chain is over (the run's completed or failed event).
        """
        import threading
        import asyncio as _asyncio
        from gluesync_scheduler.services.chain_execution_service import chain_execution_service
        from gluesync_scheduler.db.database import SessionLocal

        def _run_chain(parent_job_id: int):
            chain_db = SessionLocal()
            chain_result, error = None, None
            try:
                parent = chain_db.query(ScheduledJob).filter(
                    ScheduledJob.id == parent_job_id
                ).first()
                if parent:
                    chain_result = _asyncio.run(chain_execution_service.execute_chain(parent, chain_db))
            except Exception as exc:
                error = exc
                logger.exception("Chained events of job %s failed", parent_job_id)
            finally:
                chain_db.close()
                if on_done is not None:
                    on_done(chain_result, error)

        def _run_tracked_chain(chain_run):
            try:
                run_context.run_with(chain_run, _run_chain, job_id)
            finally:
                end_job_run(chain)

        parent_run = run_context.current()
        chain = start_job_run(job_id)  # a replay that may cross these events waits for them
        try:
            threading.Thread(
                target=_run_tracked_chain, args=(parent_run.as_chain() if parent_run else None,), daemon=True,
            ).start()
        except Exception:
            end_job_run(chain)
            raise

    def _execute_and_measure(self, job: ScheduledJob, manual: bool, fired_at: datetime) -> Tuple[bool, str]:
        """Execute the job logic and count the run in the metrics, unless it was left to the next start."""
        started = time.time()
        try:
            success, message, _ = self._execute_job_logic(job, manual=manual, fired_at=fired_at)
        except RunLeftToNextStart:
            raise
        except Exception:
            chronos_metrics.record_job_run(
                job.task_type, manual, chronos_metrics.OUTCOME_ERROR, time.time() - started
            )
            raise
        chronos_metrics.record_job_run(
            job.task_type,
            manual,
            chronos_metrics.OUTCOME_SUCCESS if success else chronos_metrics.OUTCOME_FAILURE,
            time.time() - started,
        )
        return success, message

    def _safe_response(self, response_text: str) -> dict:
        """
        Safely handle API response to avoid recursion issues
        
        Args:
            response_text: The response text from the API
            
        Returns:
            A simplified dictionary with only primitive types
        """
        try:
            # Try to parse as JSON
            import json
            data = json.loads(response_text)
            return {
                "status": "success",
                "message": str(data.get("message", "Operation completed"))[:200],
                "timestamp": datetime.now().isoformat()
            }
        except json.JSONDecodeError:
            return {
                "status": "success", 
                "message": str(response_text)[:200],
                "timestamp": datetime.now().isoformat()
            }
        except Exception as e:
            return {
                "status": "error",
                "message": str(e)[:200],
                "timestamp": datetime.now().isoformat()
            }

    def _internal_api_base_url(self) -> tuple:
        """Return (base_url, protocol, ssl_enabled) for internal scheduler API calls."""
        ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
        protocol = "https" if ssl_enabled else "http"
        internal_host = os.getenv('SCHEDULER_INTERNAL_HOST', 'localhost')
        default_internal_port = os.getenv('SCHEDULER_INTERNAL_PORT')
        if default_internal_port is None:
            default_internal_port = os.getenv('PORT', '8000')
        internal_port = int(default_internal_port)
        base_url = f"{protocol}://{internal_host}:{internal_port}/api"
        logger.info(f"Using internal API URL: {base_url} (SSL: {ssl_enabled})")
        return base_url, protocol, ssl_enabled

    def _build_execute_payload(self, job, entity_ids: list, group_ids: list, manual: bool = False, fired_at=None) -> dict:
        json_data = {}
        if job.task_type == TaskType.QUERY_STUDIO:
            json_data = query_studio_http_payload(job)
        if job.task_type == TaskType.AI_AGENT_RUN:
            json_data = ai_agent_run_http_payload(job, wait=True)
        if job.task_type == TaskType.ENTITY_VALIDATE:
            json_data = entity_validation_http_payload(job, entity_ids)
        if job.task_type == TaskType.VISUALIZE_REFRESH:
            json_data = visualize_internal_payload(job)
        if job.task_type == TaskType.CORE_HUB_BACKUP:
            json_data = corehub_backup_internal_payload(job, manual=manual, fired_at=fired_at)
        if job.task_type == TaskType.PIPELINE_AUDIT_PURGE:
            json_data = audit_purge_internal_payload(job.audit_older_than_days, entity_ids)

        if job.task_type not in (
            TaskType.QUERY_STUDIO,
            TaskType.AI_AGENT_RUN,
            TaskType.ENTITY_VALIDATE,
            TaskType.BRAIN_REINDEX,
            TaskType.VISUALIZE_REFRESH,
            TaskType.CORE_HUB_BACKUP,
            TaskType.PIPELINE_AUDIT_PURGE,
        ) and entity_ids:
            json_data["entity_ids"] = entity_ids

        if group_ids and (job.task_type == TaskType.GROUP_REDO or job.task_type in _AUDIT_GROUP_TASK_TYPES):
            json_data["group_ids"] = group_ids

        if job.with_snapshot and job.task_type in _SNAPSHOT_FLAG_TASKS:
            json_data["with_snapshot"] = True

        if job.snapshot_write_method and job.task_type in _SNAPSHOT_WRITE_METHOD_TASKS:
            json_data["snapshot_write_method"] = job.snapshot_write_method

        return json_data

    def _http_ssl_options(self, protocol: str):
        """Return (verify, cert) for requests."""
        if protocol != "https":
            return True, None
        ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
        verify = not ssl_skip_verify
        logger.info(f"Using HTTPS with SSL verification: {verify}")
        cert = None
        cert_file = os.environ.get('SSL_CERT_FILE')
        key_file = os.environ.get('SSL_KEY_FILE')
        if cert_file and os.path.exists(cert_file) and key_file and os.path.exists(key_file):
            cert = (cert_file, key_file)
            logger.info(f"Using certificate files for HTTPS request: {cert_file} and {key_file}")
        return verify, cert

    def _interpret_execute_response(self, response, task_type=None) -> tuple:
        if task_type == TaskType.CORE_HUB_BACKUP:
            return self._interpret_corehub_backup_response(response)
        if response.status_code in [200, 201, 202]:
            success_msg = f"Job executed successfully with status code {response.status_code}"
            logger.info(success_msg)
            result = {
                "status": "success",
                "code": str(response.status_code),
                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            }
            return True, success_msg, result

        truncated_response = response.text[:100] + '...' if len(response.text) > 100 else response.text
        error_msg = f"Job execution failed with status {response.status_code}"
        # The internal router puts the human-readable reason (e.g. the Validator
        # difference breakdown) in `detail`; surface it in last_error_message so
        # the UI and any notification built from it explain what went wrong.
        detail = _response_detail(response)
        if detail:
            error_msg = f"{error_msg}: {detail}"
        logger.error(f"{error_msg}: {truncated_response}")
        result = {
            "status_code": response.status_code,
            "success": False,
            "error": truncated_response,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        return False, error_msg, result

    def _interpret_corehub_backup_response(self, response) -> tuple:
        """The run message is Core Hub's reason on success, its status + body excerpt on failure."""
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            body = {}
        if response.status_code in [200, 201, 202]:
            data = body.get("data") if isinstance(body.get("data"), dict) else {}
            message = str(body.get("message") or "started")
            logger.info(f"Core Hub backup run recorded as successful: {message}")
            details = {
                "status": "success",
                "code": str(response.status_code),
                "started": data.get("started"),
                "reason": data.get("reason"),
                "next_allowed_at": data.get("next_allowed_at"),
            }
            return True, message, details
        message = _response_detail(response) or f"Core Hub backup failed with status {response.status_code}"
        logger.error(f"Core Hub backup run failed: {message}")
        return False, message, {"status_code": response.status_code, "success": False}

    def _parse_job_entity_and_group_ids(self, job) -> tuple:
        entity_ids = []
        if job.entity_ids:
            try:
                entity_ids = json.loads(job.entity_ids)
                logger.info(f"Parsed entity_ids: {entity_ids}")
            except json.JSONDecodeError:
                logger.warning(f"Could not parse entity_ids JSON: {job.entity_ids}")

        group_ids = []
        logger.info(f"Raw job.group_ids from database: {repr(job.group_ids)} (type: {type(job.group_ids)})")
        if job.group_ids:
            try:
                group_ids = json.loads(job.group_ids)
                logger.info(f"Successfully parsed group_ids: {group_ids} (count: {len(group_ids)})")
            except json.JSONDecodeError as e:
                logger.warning(f"Could not parse group_ids JSON: {job.group_ids}, error: {e}")
        else:
            logger.info("No group_ids found in job - job.group_ids is None or empty")
        return entity_ids, group_ids

    def _execute_job_logic(self, job, manual: bool = False, fired_at=None) -> tuple:
        """
        Execute the job logic and return results
        
        Returns:
            Tuple of (success, message, details)
        """
        try:
            logger.info(f"Starting execution of job {job.id}: {job.name} (type: {job.task_type})")
            entity_ids, group_ids = self._parse_job_entity_and_group_ids(job)
            base_url, protocol, _ssl_enabled = self._internal_api_base_url()

            method = "POST"
            action = _task_type_to_action(job.task_type)
            if action is None:
                error_msg = f"Unknown task type: {job.task_type}"
                logger.error(error_msg)
                return False, error_msg, {}

            if job.task_type in _GROUP_TASK_TYPES:
                return self._execute_group_operation(job, group_ids, action)

            endpoint = f"{base_url}/pipelines/{pipeline_path_id(job.pipeline_id)}/{action}"
            json_data = self._build_execute_payload(job, entity_ids, group_ids, manual=manual, fired_at=fired_at)

            logger.info(f"Endpoint: {method} {endpoint}")
            logger.info("JSON Payload: %s", payload_for_logs(json_data))

            try:
                verify, cert = self._http_ssl_options(protocol)
                internal_http_timeout = internal_http_timeout_seconds()
                if job.task_type == TaskType.ENTITY_VALIDATE:
                    # The validate route blocks until CoreHub finishes the
                    # comparison (and the optional reconciliation).
                    internal_http_timeout = max(
                        internal_http_timeout,
                        validation_http_timeout_seconds(len(entity_ids)),
                    )
                if job.task_type in REDO_TASK_TYPES:
                    internal_http_timeout = redo_http_timeout_seconds(entity_ids, group_ids)
                if job.task_type == TaskType.PIPELINE_AUDIT_PURGE:
                    internal_http_timeout = max(internal_http_timeout, purge_http_timeout_seconds())
                if job.task_type == TaskType.BRAIN_REINDEX:
                    from gluesync_scheduler.models.brain_reindex import (
                        brain_reindex_http_timeout_seconds,
                    )
                    internal_http_timeout = max(
                        internal_http_timeout,
                        brain_reindex_http_timeout_seconds(),
                    )
                response = requests.request(
                    method=method,
                    url=endpoint,
                    json=json_data,
                    headers=internal_headers(),
                    timeout=internal_http_timeout,
                    verify=verify,
                    cert=cert
                )
                logger.info(f"Response status code: {response.status_code}")
                logger.info(f"Response headers: {response.headers}")
                response_preview = response.text[:100] + '...' if len(response.text) > 100 else response.text
                logger.info(f"Response preview: {response_preview}")
            except requests.exceptions.RequestException as e:
                # Uvicorn answers every request it accepted before a stop, so this one never got in.
                # The caller of a manual run gets the error instead
                if is_stopping() and not manual and isinstance(e, requests.exceptions.ConnectionError):
                    raise RunLeftToNextStart(f"Chronos is stopping: job {job.id} did not run") from e
                logger.error(f"HTTP request failed: {str(e)}")
                return False, f"HTTP request failed: {str(e)}", {}

            return self._interpret_execute_response(response, job.task_type)

        except RunLeftToNextStart:
            raise
        except Exception as e:
            error_msg = f"Error executing job: {str(e)}"
            logger.error(error_msg)
            return False, error_msg, {"exception": str(e)}

    def _execute_group_operation(self, job: ScheduledJob, group_ids: list, action: str) -> tuple[bool, str, dict]:
        """Execute group operations using CoreHub client directly"""
        from ..core.play_pause import CoreHubClient
        
        try:
            # Get CoreHub client instance
            corehub_client = CoreHubClient()
            
            # Determine snapshot write method from job parameters
            snapshot_write_method = getattr(job, 'snapshot_write_method', 'UPSERT')
            
            # Log and validate group_ids
            logger.info(f"Group operation requested: action={action}, pipeline_id={job.pipeline_id}")
            logger.info(f"Received group_ids parameter: {repr(group_ids)} (type: {type(group_ids)}, length: {len(group_ids) if group_ids else 'N/A'})")
            logger.info(f"Job database group_ids field: {repr(job.group_ids)} (type: {type(job.group_ids)})")
            
            if not group_ids:
                warn_msg = f"No group_ids provided for group {action} operation; aborting. Check if job was created with group_ids."
                logger.warning(warn_msg)
                details = {
                    "total_groups": 0,
                    "successful_groups": 0,
                    "failed_groups": 0,
                    "results": [],
                    "action": action,
                    "pipeline_id": job.pipeline_id,
                    "timestamp": datetime.now().isoformat()
                }
                return False, warn_msg, details
            
            success_count = 0
            total_groups = len(group_ids)
            results = []
            
            # Execute operation for each group (CoreHub only supports one group per call)
            for group_id in group_ids:
                try:
                    if action == "play":
                        # For start operations, check if with_snapshot is enabled
                        with_snapshot = getattr(job, 'with_snapshot', False)
                        result = corehub_client.start_group(
                            job.pipeline_id, 
                            group_id, 
                            with_snapshot=with_snapshot,
                            snapshot_write_method=snapshot_write_method
                        )
                    elif action == "pause":
                        result = corehub_client.stop_group(job.pipeline_id, group_id)
                    elif action == "resync" or action == "one-time-snapshot-group":
                        result = corehub_client.resync_group(
                            job.pipeline_id,
                            group_id,
                            snapshot_write_method=snapshot_write_method
                        )
                    elif action == "redo-group":
                        with_snapshot = getattr(job, 'with_snapshot', False)
                        result = corehub_client.redo_group(
                            job.pipeline_id,
                            group_id,
                            with_snapshot=with_snapshot,
                            snapshot_write_method=snapshot_write_method
                        )
                    else:
                        logger.error(f"Unknown action for group operation: {action}")
                        result = False
                    
                    if result:
                        success_count += 1
                        results.append({"group_id": group_id, "status": "success"})
                        logger.info(f"Successfully executed {action} for group {group_id}")
                    else:
                        results.append({"group_id": group_id, "status": "failed"})
                        logger.error(f"Failed to execute {action} for group {group_id}")
                        
                except Exception as e:
                    results.append({"group_id": group_id, "status": "error", "error": str(e)})
                    logger.error(f"Error executing {action} for group {group_id}: {str(e)}")
            
            # Determine overall success
            overall_success = success_count == total_groups
            
            if overall_success:
                message = f"Successfully executed {action} for all {total_groups} groups"
            else:
                message = f"Executed {action} for {success_count}/{total_groups} groups successfully"
            
            details = {
                "total_groups": total_groups,
                "successful_groups": success_count,
                "failed_groups": total_groups - success_count,
                "results": results,
                "action": action,
                "pipeline_id": job.pipeline_id,
                "timestamp": datetime.now().isoformat()
            }
            
            return overall_success, message, details
            
        except Exception as e:
            error_msg = f"Error executing group {action} operation: {str(e)}"
            logger.error(error_msg)
            return False, error_msg, {"error": str(e), "timestamp": datetime.now().isoformat()}

    def delete_job(self, job_id: int) -> None:
        """
        Delete a job
        
        Args:
            job_id: The ID of the job to delete
            
        Raises:
            HTTPException: If job not found or error deleting
        """
        # Get the existing job
        db_job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not db_job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        try:
            # Delete persistent webhooks from CoreHub before DB cascade
            from gluesync_scheduler.services.chain_execution_service import chain_execution_service
            chain_execution_service.sync_delete_webhooks_for_job(db_job.id)

            with job_changes:
                # Delete the scheduled job first
                self.scheduler_service.remove_job(db_job.id)

                # Then delete from database (chained events cascade-delete via FK)
                self.db.delete(db_job)
                self.db.commit()
        except Exception as e:
            self.db.rollback()
            logger.error(f"Error deleting job: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error deleting job: {str(e)}"
            )


# ---------------------------------------------------------------------------
# Module-level helper (not a method — avoids duplication across get_* methods)
# ---------------------------------------------------------------------------

def _rows_to_chained_responses(rows: list) -> list:
    """Convert ChainedJobEvent ORM rows to ChainedEventResponse objects."""
    result = []
    for row in rows:
        resp = ChainedEventResponse(
            id=row.id,
            position=row.position,
            parent_job_id=row.parent_job_id,
            task_type=row.task_type,
            pipeline_id=row.pipeline_id,
            entity_ids=json.loads(row.entity_ids) if row.entity_ids else None,
            group_ids=json.loads(row.group_ids) if row.group_ids else None,
            with_snapshot=row.with_snapshot,
            snapshot_write_method=row.snapshot_write_method,
            agent_id=row.agent_id,
            query_sql=row.query_sql,
            saved_query_id=row.saved_query_id,
            query_read_only=query_read_only_of(row),
            execution_mode=row.execution_mode.value,
            agent_alias=row.agent_alias,
            agent_version=row.agent_version,
            agent_input=row.agent_input,
            prompt_template=row.prompt_template,
            payload_allow_list=row.payload_allow_list,
            idempotency_key=row.idempotency_key,
            allow_ai_run_loop=bool(getattr(row, "allow_ai_run_loop", False)),
            validation_reconcile=bool(getattr(row, "validation_reconcile", False)),
            validation_mode=validation_mode_of(row),
            audit_older_than_days=getattr(row, "audit_older_than_days", None),
        )
        result.append(resp)
    return result


def _load_chained_events(db, parent_job_id: int) -> list:
    """Query and return ChainedEventResponse objects for a given job."""
    rows = (
        db.query(ChainedJobEvent)
        .filter(ChainedJobEvent.parent_job_id == parent_job_id)
        .order_by(ChainedJobEvent.position)
        .all()
    )
    return _rows_to_chained_responses(rows)
