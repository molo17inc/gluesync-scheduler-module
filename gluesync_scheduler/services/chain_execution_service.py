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

import asyncio
import hashlib
import hmac
import json
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Collection, Dict, List, Optional, Set

# Prefix used for all one-shot webhooks created by Chronos.
_CHRONOS_WEBHOOK_PREFIX = "chronos-sync-"
# Prefix used for platform event trigger flow webhooks.
_CHRONOS_PLATFORM_WEBHOOK_PREFIX = "chronos-platform-"
# Header carrying the per-flow secret on platform-event callbacks (see platform_webhook_secret).
PLATFORM_WEBHOOK_SECRET_HEADER = "X-Chronos-Webhook-Secret"


def platform_webhook_secret(flow_id: int, secret_token: str) -> str:
    """The secret Core Hub sends back on a platform-event callback for one trigger flow.

    Derived from the flow's own secret token, so rotating the token changes it (the webhook is
    re-registered then) and the token itself never leaves Chronos.
    """
    return hmac.new(
        secret_token.encode("utf-8"),
        f"chronos-platform-event:{flow_id}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _flow_webhook_secret(flow_id: int) -> Optional[str]:
    from gluesync_scheduler.db.database import SessionLocal
    from gluesync_scheduler.models.models import TriggerFlow
    db = SessionLocal()
    try:
        flow = db.query(TriggerFlow).filter(TriggerFlow.id == flow_id).first()
        if flow is None or not flow.secret_token:
            return None
        return platform_webhook_secret(flow.id, flow.secret_token)
    finally:
        db.close()

import requests
from sqlalchemy.orm import Session

from gluesync_scheduler.core import metrics as chronos_metrics
from gluesync_scheduler.core.internal_auth import internal_headers, internal_http_timeout_seconds
from gluesync_scheduler.models.redo import REDO_TASK_TYPES, redo_http_timeout_seconds

from gluesync_scheduler.models.models import ChainedJobEvent, ExecutionMode, ScheduledJob, TaskType, query_read_only_of, query_studio_http_payload
from gluesync_scheduler.models.ai_agent_run import (
    ai_agent_run_http_payload,
    build_run_input,
    chronos_correlation_id,
    interpolate_idempotency_key,
    loop_guard_error,
    parse_json_object,
    pipeline_path_id,
    source_run_or_fire_id,
)
from gluesync_scheduler.models.entity_validation import (
    VALIDATION_MODE_FULL,
    entity_validation_http_payload,
    validation_http_timeout_seconds,
    validation_mode_of,
)
from gluesync_scheduler.models.visualize_refresh import visualize_internal_payload
from gluesync_scheduler.models.corehub_backup import chain_event_payload as corehub_backup_chain_payload


# ---------------------------------------------------------------------------
# Shared execution unit — projection target for both ChainedJobEvent and
# TriggerFlowEvent so the execution engine stays DRY.
# ---------------------------------------------------------------------------

@dataclass
class ExecutableEvent:
    """Minimal representation of a single action understood by the execution engine."""
    id: int
    position: int
    task_type: TaskType
    pipeline_id: str
    entity_ids: Optional[str]        # raw JSON string, same as DB column
    group_ids: Optional[str]
    with_snapshot: bool
    snapshot_write_method: str
    execution_mode: ExecutionMode
    agent_id: Optional[str] = None
    query_sql: Optional[str] = None
    saved_query_id: Optional[str] = None
    query_read_only: bool = True
    agent_alias: Optional[str] = None
    agent_version: Optional[int] = None
    agent_input: Optional[Any] = None
    prompt_template: Optional[str] = None
    payload_allow_list: Optional[Any] = None
    idempotency_key: Optional[str] = None
    allow_ai_run_loop: bool = False
    validation_reconcile: bool = False
    validation_mode: str = VALIDATION_MODE_FULL
    viz_id: Optional[str] = None
    visualize_parameters: Optional[Any] = None
    audit_older_than_days: Optional[int] = None
    schedule_id: Optional[int] = None
    resolved_input: Optional[dict] = None
    resolved_idempotency_key: Optional[str] = None
    correlation_id: Optional[str] = None
    event_payload: Optional[dict] = None

    @staticmethod
    def from_chained(event: "ChainedJobEvent") -> "ExecutableEvent":
        """Project a chained or trigger-flow event onto the shared execution unit."""
        return ExecutableEvent(
            id=event.id,
            position=event.position,
            task_type=event.task_type,
            pipeline_id=event.pipeline_id,
            entity_ids=event.entity_ids,
            group_ids=event.group_ids,
            with_snapshot=event.with_snapshot,
            snapshot_write_method=event.snapshot_write_method,
            execution_mode=event.execution_mode,
            agent_id=getattr(event, "agent_id", None),
            query_sql=getattr(event, "query_sql", None),
            saved_query_id=getattr(event, "saved_query_id", None),
            query_read_only=query_read_only_of(event),
            agent_alias=getattr(event, "agent_alias", None),
            agent_version=getattr(event, "agent_version", None),
            agent_input=getattr(event, "agent_input", None),
            prompt_template=getattr(event, "prompt_template", None),
            payload_allow_list=getattr(event, "payload_allow_list", None),
            idempotency_key=getattr(event, "idempotency_key", None),
            allow_ai_run_loop=bool(getattr(event, "allow_ai_run_loop", False)),
            validation_reconcile=bool(getattr(event, "validation_reconcile", False)),
            validation_mode=validation_mode_of(event),
            viz_id=getattr(event, "viz_id", None),
            visualize_parameters=getattr(event, "visualize_parameters", None),
            audit_older_than_days=getattr(event, "audit_older_than_days", None),
            schedule_id=getattr(event, "parent_job_id", None),
        )

    @staticmethod
    def from_trigger(event) -> "ExecutableEvent":
        """Project a trigger-flow event; same attribute names as chained events."""
        return ExecutableEvent.from_chained(event)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers to resolve runtime URLs
# ---------------------------------------------------------------------------

# Template expanded by CoreHub at webhook delivery time via WebhookUrlResolver.
# Must NOT be replaced with a concrete localhost URL — CoreHub resolves the
# connected Chronos module address (scheme/host/port) from the SDK session.
_CHRONOS_ADDRESS_TEMPLATE = "{{chronos_address}}"


def _get_chronos_callback_base() -> str:
    """Best-effort concrete base URL for *human-facing* Chronos links.

    Used only for display defaults (e.g. TriggerFlow fire URL shown in APIs).
    The UI is expected to override those with the browser origin
    (``window.location.origin + '/chronos'``).

    Do **not** use this for CoreHub→Chronos webhook callbacks. Those must use
    ``{{chronos_address}}`` so CoreHub resolves the live module address.
    """
    url = os.getenv("CHRONOS_CALLBACK_URL", "").rstrip("/")
    if url:
        return url
    port = int(os.getenv("PORT", "1717"))
    host = os.getenv("SCHEDULER_INTERNAL_HOST", "localhost")
    ssl_enabled = os.getenv("SSL_ENABLED", "False").lower() in ("true", "1", "t")
    proto = "https" if ssl_enabled else "http"
    return f"{proto}://{host}:{port}"


def _corehub_chronos_webhook_url(path: str) -> str:
    """Build a CoreHub webhook URL that targets Chronos via address template.

    ``path`` should start with ``/`` (e.g. ``/api/webhooks/notify``).
    CoreHub expands ``{{chronos_address}}`` at delivery time.
    """
    if not path.startswith("/"):
        path = f"/{path}"
    return f"{_CHRONOS_ADDRESS_TEMPLATE}{path}"


def _get_corehub_base() -> str:
    """Return the corehub base URL (without trailing slash)."""
    from gluesync_scheduler.core.play_pause import CoreHubClient
    client = CoreHubClient()
    url = client._get_current_corehub_url()   # uses existing discovery logic
    return url.rstrip("/") if url else ""


def _get_corehub_auth_headers() -> dict:
    """Return headers with the Bearer token for CoreHub API authentication."""
    from gluesync_scheduler.core.play_pause import CoreHubClient
    client = CoreHubClient()
    token, _ = client._get_current_token()
    from gluesync_scheduler.core.run_context import initiator_headers
    headers = {"Content-Type": "application/json", **initiator_headers()}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _get_corehub_ssl_verify() -> bool:
    """Return whether SSL certificate verification should be enabled."""
    ssl_enabled = os.getenv("SSL_ENABLED", "False").lower() in ("true", "1", "t")
    ssl_skip_verify = os.getenv("SSL_SKIP_VERIFY", "False").lower() in ("true", "1", "t")
    return not ssl_skip_verify if ssl_enabled else True


# HTTP statuses CoreHub returns for a successful webhook-list PUT.
_WEBHOOK_PUT_OK = (200, 201, 202, 204)


async def _get_webhook_list(
    config_endpoint: str, auth_headers: dict, ssl_verify: bool
) -> requests.Response:
    """GET the CoreHub webhook list in a worker thread."""
    return await asyncio.to_thread(
        requests.get, config_endpoint, headers=auth_headers, timeout=10, verify=ssl_verify,
    )


async def _put_webhook_list(
    config_endpoint: str, webhooks: list, auth_headers: dict, ssl_verify: bool
) -> requests.Response:
    """PUT the full CoreHub webhook list in a worker thread."""
    return await asyncio.to_thread(
        requests.put,
        config_endpoint,
        json=webhooks,
        headers=auth_headers,
        timeout=10,
        verify=ssl_verify,
    )


def _json_list(response: requests.Response) -> Optional[list]:
    """Return the response body when it is a JSON list, else None."""
    try:
        data = response.json()
    except Exception:
        return None
    return data if isinstance(data, list) else None


def _run_coroutine_blocking(coro_factory, thread_error: str) -> None:
    """Run ``coro_factory()`` to completion from sync code.

    Uses ``asyncio.run``; when an event loop is already running in this
    thread, runs a fresh coroutine in a helper thread (waiting up to 30 s).
    Exceptions other than that ``RuntimeError`` propagate to the caller.
    """
    coro = coro_factory()
    try:
        asyncio.run(coro)
    except RuntimeError:
        # Event loop already running — fall back to thread.
        # Close the coroutine created above to avoid a
        # "coroutine was never awaited" RuntimeWarning, then recreate it
        # inside the thread.
        coro.close()

        def _run():
            try:
                asyncio.run(coro_factory())
            except Exception as exc:
                logger.exception("%s: %s", thread_error, exc)

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        t.join(timeout=30)


def _task_type_to_webhook_events(task_type: TaskType) -> list:
    """The WebhookEventType enum names (WebhookEventType.kt) that signal the end of a step; empty when none is needed.

    Core Hub answers an exit from maintenance first and restarts the entities afterwards, which their status does not
    show. The other steps are over when Core Hub answers, or when the status of their entities says so (_StepWatch).
    """
    return ["PIPELINE_EXIT_MAINTENANCE"] if task_type == TaskType.PIPELINE_EXIT_MAINTENANCE else []


_ONE_TIME_SNAPSHOT_TASK_TYPES = (TaskType.ENTITY_SNAPSHOT, TaskType.PIPELINE_SNAPSHOT, TaskType.GROUP_SNAPSHOT)
# Steps that can leave a snapshot running when Core Hub answers them. The entity status says when it is over; the events
# cannot: there is one per entity whose state changes, none when nothing changes, and the end of a snapshot is reported
# before CDC runs. Core Hub stores the status of every entity before it answers, so a snapshot that is still queued
# already shows as active.
_WATCHED_TASK_TYPES = (
    *_ONE_TIME_SNAPSHOT_TASK_TYPES,
    TaskType.ENTITY_START, TaskType.PIPELINE_START, TaskType.GROUP_START,
    TaskType.ENTITY_REDO, TaskType.PIPELINE_REDO, TaskType.GROUP_REDO,
)
# Steps that are over when Core Hub answers.
_ANSWERED_TASK_TYPES = (
    TaskType.ENTITY_STOP, TaskType.PIPELINE_STOP, TaskType.GROUP_STOP, TaskType.PIPELINE_ENTER_MAINTENANCE,
)
_GROUP_TASK_TYPES = (TaskType.GROUP_START, TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT, TaskType.GROUP_REDO)
_STATUS_POLL_SECONDS = 5.0
# Between the end of a snapshot and CDC, Core Hub shows an entity as doing nothing, and a stop sent then stops nothing.
# After a start or redo, an entity doing nothing for this long is taken for one that will not run CDC.
_IDLE_SECONDS = 60.0


class PrecedingStepError(Exception):
    """The step before a sync event failed or did not end in time; the message says why."""


class _StepWatch:
    """Reads from Core Hub whether a step (a job or chained event) on entities, groups or a pipeline is over."""

    def __init__(self, step):
        from gluesync_scheduler.core.play_pause import CoreHubClient
        self._client = CoreHubClient()
        self._step = step
        # Chronos sends the entity_ids of a pipeline step too. None: the whole pipeline, or groups not read yet.
        self._by_group = step.task_type in _GROUP_TASK_TYPES
        self._entity_ids: Optional[Set[str]] = None if self._by_group else set(_parse_json_list(step.entity_ids)) or None
        self._statuses: Optional[List[Dict[str, Any]]] = None
        self._snapshotted: Set[str] = set()
        self._progress_unread = False
        self._snapshot_only: Optional[Set[str]] = None
        self._idle_since: Optional[float] = None

    def is_over(self) -> bool:
        """One read; False also when it failed. Raises PrecedingStepError when a snapshot was stopped before its end.

        Core Hub retries a snapshot whose read fails, and shows it as active meanwhile.
        """
        pipeline_id = self._step.pipeline_id
        if self._by_group and self._entity_ids is None:
            self._entity_ids = self._client.get_groups_entity_ids(pipeline_id, _parse_json_list(self._step.group_ids))
            if self._entity_ids is None:
                return False
        statuses = self._client.read_entity_statuses(pipeline_id)
        if statuses is None:
            return False
        self._statuses = [s for s in statuses if self._entity_ids is None or s["entityId"] in self._entity_ids]
        snapshotting = {s["entityId"] for s in self._statuses if s.get("isMigrationActive")}
        self._snapshotted |= snapshotting
        self._progress_unread = False
        if snapshotting:
            self._idle_since = None
            return False
        return self._snapshots_completed() and self._cdc_settled()

    def _snapshots_completed(self) -> bool:
        # An entity deleted meanwhile has no status any more, and no snapshot to wait for.
        snapshotted = sorted(self._snapshotted & {s["entityId"] for s in self._statuses})
        if not snapshotted:
            return True
        unfinished = self._client.get_unfinished_snapshots(self._step.pipeline_id, snapshotted)
        if unfinished:
            raise PrecedingStepError(f"the snapshot of {', '.join(unfinished)} stopped before its end")
        self._progress_unread = unfinished is None
        return not self._progress_unread

    def _idle(self) -> List[str]:
        return [s["entityId"] for s in self._statuses
                if not s.get("isSyncActive") and s["entityId"] not in (self._snapshot_only or ())]

    def _cdc_settled(self) -> bool:
        if self._step.task_type in _ONE_TIME_SNAPSHOT_TASK_TYPES or not self._idle():
            return True
        if self._snapshot_only is None:
            self._snapshot_only = self._client.get_snapshot_only_entity_ids(self._step.pipeline_id)
        idle = self._idle()
        if not idle:
            return True
        now = time.monotonic()
        if self._idle_since is None:
            self._idle_since = now
        if now - self._idle_since < _IDLE_SECONDS:
            return False
        logger.warning("Entities %s do not run CDC after %s", idle, self._step.task_type)
        return True

    def describe(self) -> str:
        """What the entities were last seen doing."""
        if self._statuses is None:
            return "Core Hub's entity status could not be read"
        snapshotting = []
        for status in self._statuses:
            if status.get("isMigrationActive"):
                error = (status.get("errorState") or {}).get("message")
                snapshotting.append(f"{status['entityId']} ({error})" if error else status["entityId"])
        if snapshotting:
            return f"still snapshotting {', '.join(snapshotting)}"
        if self._progress_unread:
            return "the progress of its snapshots could not be read"
        return f"{', '.join(self._idle())} not running CDC yet (an idle entity is waited for up to {_IDLE_SECONDS:.0f} s)"


def _sync_events_with_preceding(events: list, job) -> list:
    """(event, step before it) for each SYNC event of the chain of ``job``."""
    by_position = {event.position: event for event in events}
    return [
        (event, by_position.get(event.position - 1, job))
        for event in events if event.execution_mode == ExecutionMode.SYNC
    ]


def _completion_webhook(event, preceding) -> Optional[Dict[str, Any]]:
    """The Core Hub webhook that tells ``event`` that the step before it is over; None when it needs none."""
    enabled_events = _task_type_to_webhook_events(preceding.task_type)
    if not enabled_events:
        return None
    correlation_key = str(event.id)
    return {
        "id": f"{_CHRONOS_WEBHOOK_PREFIX}{correlation_key}",
        "name": f"chronos-event-{event.id}",
        # CoreHub expands {{chronos_address}} to the connected Chronos module.
        # Never use localhost here — that makes CoreHub POST to itself.
        "webhookUrl": _corehub_chronos_webhook_url("/api/webhooks/notify"),
        "enabled": True,
        "enabledEvents": enabled_events,
        # What the preceding step acts on, not the event: they can be on different pipelines.
        "pipelineFilter": [preceding.pipeline_id] if preceding.pipeline_id else [],
        "entityFilter": [],
        "groupFilter": [],
        "customHeaders": {
            "X-Event-ID": correlation_key,
            "EXT_MODULE": "chronos",
        },
        "skipTlsVerification": True,
        "retryConfig": {
            "maxRetries": 0,
            "initialDelayMs": 0,
            "backoffMultiplier": 1.0,
            "maxDelayMs": 0,
        },
    }


def _listens_for_the_same(webhook: Dict[str, Any], expected: Dict[str, Any]) -> bool:
    return all((webhook.get(key) or []) == expected[key]
               for key in ("enabledEvents", "pipelineFilter", "entityFilter", "groupFilter"))


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------

class ChainExecutionService:
    """Executes chained events sequentially after a parent job completes.

    Async mode  → fire-and-forget; the next event starts immediately after
                  the previous one has been *triggered* (not waited on).
    Sync mode   → wait for the end of the preceding step, then fire the event.
                  Core Hub's answer ends a stop; after a start, snapshot or redo
                  the entity status is polled.  Only an exit from maintenance is
                  waited for with a webhook, persistent and registered at job
                  create/update time.
    """

    # Class-level registry so the webhook router can signal a waiting coroutine.
    # Uses threading.Event because the chain runs in a separate thread with its
    # own event loop, while notify_webhook_received is called from the main
    # FastAPI event loop. asyncio.Event does NOT work across event loops.
    _pending: Dict[str, threading.Event] = {}

    # Pre-arrival buffer: callbacks that arrive before _wait_for_webhook is
    # called are stored here so the waiter can consume them immediately.
    # Only populated when the key is in _active_listeners.
    _pre_arrival: Dict[str, bool] = {}

    # Active listening window: correlation keys for which a chain is currently
    # executing and expecting a callback.  Callbacks for keys NOT in this set
    # are rejected by notify_webhook_received so that stale events (e.g. a
    # manual pipeline action that fires the same webhook outside the
    # scheduled window) are not consumed by the next chain run.
    _active_listeners: Set[str] = set()

    # Why the webhook of an event could not be registered, by event ID.
    _webhook_errors: Dict[int, str] = {}

    # Jobs edited while their chain ran: the webhooks the run listens for are refreshed at its end. By job ID, the IDs of
    # their events.
    _refresh_after_run: Dict[int, Set[int]] = {}
    _listeners_lock = threading.Lock()

    # Serializes all CoreHub webhook-list mutations (GET-then-PUT) to prevent
    # concurrent register/delete operations from overwriting each other.
    # Created lazily per-event-loop because the chain runs in a separate thread.
    _webhook_list_lock: Optional[asyncio.Lock] = None

    # Strong refs for fire-and-forget asyncio tasks (prevent GC before completion).
    _background_tasks: Set[asyncio.Task] = set()

    def _get_webhook_list_lock(self) -> asyncio.Lock:
        """Get or create the asyncio.Lock for the current event loop."""
        if self._webhook_list_lock is None:
            self._webhook_list_lock = asyncio.Lock()
        return self._webhook_list_lock

    # ---------------------------------------------------------------------------
    # Public entry points
    # ---------------------------------------------------------------------------

    def _open_sync_listening_window(self, events: List[ChainedJobEvent], job: ScheduledJob) -> Set[str]:
        """Register SYNC event keys so callbacks are accepted during this chain run."""
        sync_event_keys: Set[str] = set()
        for event in events:
            if event.execution_mode == ExecutionMode.SYNC:
                key = str(event.id)
                sync_event_keys.add(key)
                # Clean up any stale pre-arrival buffer from a previous run
                self._pre_arrival.pop(key, None)

        with self._listeners_lock:
            self._active_listeners.update(sync_event_keys)
        logger.info(
            "Active listening window opened for job %d: %d sync event(s) %s",
            job.id, len(sync_event_keys), sorted(sync_event_keys) if sync_event_keys else "[]",
        )
        return sync_event_keys

    def _close_sync_listening_window(self, sync_event_keys: Set[str], job_id: int) -> Optional[Set[int]]:
        """Close the listening window and clear pre-arrival buffers for these keys.

        When the job was edited meanwhile, returns the IDs of the events whose webhooks were left as they were.
        """
        with self._listeners_lock:
            self._active_listeners.difference_update(sync_event_keys)
            edited_event_ids = self._refresh_after_run.pop(job_id, None)
        for key in sync_event_keys:
            self._pre_arrival.pop(key, None)
        logger.info("Active listening window closed for job %d", job_id)
        return edited_event_ids

    @staticmethod
    def _sync_event_failure_message(event: ChainedJobEvent, reason: Optional[str]) -> str:
        outcome = f"did not run: {reason}" if reason else "failed"
        return f"Chained event pos={event.position} ({event.task_type}) {outcome}"

    async def _run_chained_events(
        self, job: ScheduledJob, events: List[ChainedJobEvent], db: Session, errors: list
    ) -> None:
        """Execute chained events sequentially; append to errors and stop on SYNC failure."""
        pending: List[asyncio.Task] = []
        try:
            for index, event in enumerate(events):
                logger.info(
                    "Chained event pos=%d type=%s mode=%s pipeline=%s",
                    event.position, event.task_type, event.execution_mode, event.pipeline_id,
                )
                if event.execution_mode == ExecutionMode.ASYNC:
                    # Not awaited before the next step, but finished before the chain returns.
                    pending.append(self._start_async(self._measured_async_step(event, db)))
                    continue

                # Sync: wait for the end of the preceding step, then fire the event.
                preceding = job if index == 0 else events[index - 1]
                sent = pending[-1] if index and preceding.execution_mode == ExecutionMode.ASYNC else None
                reason = None
                try:
                    success = await self._execute_sync_event(event, db, preceding, sent)
                except PrecedingStepError as exc:
                    success, reason = False, str(exc)
                chronos_metrics.record_chain_step(event.task_type, ExecutionMode.SYNC, success)
                if not success:
                    err_msg = self._sync_event_failure_message(event, reason)
                    logger.error(err_msg)
                    errors.append(err_msg)
                    break
        finally:
            errors.extend(await self._finish_async(pending))

    async def _measured_async_step(self, event: ChainedJobEvent, db: Session) -> bool:
        success = False
        try:
            success = bool(await self._execute_chained_event(event, db))
            return success
        finally:
            chronos_metrics.record_chain_step(event.task_type, ExecutionMode.ASYNC, success)

    def _start_async(self, coro) -> "asyncio.Task":
        task = asyncio.create_task(coro)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    @staticmethod
    async def _finish_async(pending: List["asyncio.Task"]) -> List[str]:
        """Wait for the async events a chain started.

        Scheduled jobs run their chain with asyncio.run() on a worker thread, which cancels every
        task still pending when the chain returns: an async event with nothing awaited after it
        was cancelled before it sent its request (sandbox finding trailing-async-chained-event-dropped).
        """
        failures: List[str] = []
        if not pending:
            return failures
        for result in await asyncio.gather(*pending, return_exceptions=True):
            if isinstance(result, BaseException):
                logger.error("Async chained event failed: %s", result)
                failures.append(f"An async event failed: {result}")
            elif not result:
                failures.append("An async event failed or timed out")
        return failures

    def _persist_chain_errors(self, job: ScheduledJob, db: Session, errors: list) -> None:
        """Persist chain errors onto the parent job so the UI can surface them."""
        if not errors:
            return
        try:
            parent = db.query(ScheduledJob).filter(
                ScheduledJob.id == job.id
            ).first()
            if parent:
                parent.last_error_message = "; ".join(errors)
                parent.last_run_error_time = datetime.now(timezone.utc)
                db.commit()
        except Exception:
            logger.exception("Failed to persist chain error to DB")

    async def execute_chain(self, job: ScheduledJob, db: Session) -> dict:
        """Called after the parent job executes successfully.

        Returns a dict with keys:
          - started: bool — whether any chained events exist
          - success: bool — whether all events completed without error
          - errors: list[str] — human-readable error messages
        """
        events: List[ChainedJobEvent] = (
            db.query(ChainedJobEvent)
            .filter(ChainedJobEvent.parent_job_id == job.id)
            .order_by(ChainedJobEvent.position)
            .all()
        )
        if not events:
            return {"started": False, "success": True, "errors": []}

        logger.info(
            "Executing chained events for job %d (%s): %d event(s)",
            job.id, job.name, len(events)
        )

        job_id = job.id
        sync_event_keys = self._open_sync_listening_window(events, job)
        errors: list[str] = []

        try:
            await self._run_chained_events(job, events, db, errors)
        finally:
            edited_event_ids = self._close_sync_listening_window(sync_event_keys, job_id)
            if edited_event_ids is not None:
                await self._refresh_webhooks_after_run(job_id, edited_event_ids)

        chain_success = len(errors) == 0
        chronos_metrics.record_chain_run(chain_success)
        self._persist_chain_errors(job, db, errors)
        return {"started": True, "success": chain_success, "errors": errors}

    async def execute_trigger_flow(
        self,
        flow_id: int,
        events: list,
        source: str = "manual",
        event_payload: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Execute a list of TriggerFlowEvent ORM objects as an ExecutableEvent chain.

        Returns True when the chain completed without stopping early, False otherwise.
        Imports TriggerFlowEvent lazily to avoid circular imports.
        """
        if not events:
            logger.info("TriggerFlow %d has no events — nothing to execute", flow_id)
            return True

        logger.info("Executing TriggerFlow %d: %d event(s)", flow_id, len(events))

        executables = []
        for event in events:
            executable = ExecutableEvent.from_trigger(event)
            if executable.task_type == TaskType.AI_AGENT_RUN:
                guard = loop_guard_error(
                    executable.task_type,
                    source,
                    event_payload,
                    executable.allow_ai_run_loop,
                )
                if guard:
                    logger.error("TriggerFlow %d event %d: %s", flow_id, event.id, guard)
                    return False
                executable.event_payload = event_payload
                executable.resolved_input = build_run_input(
                    executable.prompt_template,
                    executable.payload_allow_list,
                    parse_json_object(executable.agent_input),
                    event_payload,
                )
                executable.resolved_idempotency_key = interpolate_idempotency_key(
                    executable.idempotency_key,
                    executable.payload_allow_list,
                    event_payload,
                )
                executable.correlation_id = chronos_correlation_id(
                    flow_id,
                    event.id,
                    source_run_or_fire_id(event_payload, f"fire-{flow_id}"),
                )
            executables.append(executable)
        return await self._run_executable_list(executables)

    async def _run_executable_list(self, events: List[ExecutableEvent]) -> bool:
        """Core sequential executor for any list of ExecutableEvent items.

        ASYNC events are fire-and-forget; SYNC events are fired sequentially
        and the chain stops on the first failure.  Note: SYNC events here do
        NOT use the persistent-webhook-wait mechanism (that path is exclusive
        to scheduled chained events via execute_chain).  TriggerFlow sync
        events fire one at a time and check the HTTP response only.
        """
        pending: List[asyncio.Task] = []
        sync_ok = True
        async_failures: List[str] = []
        try:
            for event in events:
                logger.info(
                    "Executing event pos=%d type=%s mode=%s pipeline=%s",
                    event.position, event.task_type, event.execution_mode, event.pipeline_id,
                )
                if event.execution_mode == ExecutionMode.ASYNC:
                    pending.append(self._start_async(self._execute_event(event)))
                    continue
                success = await self._execute_event(event)
                if not success:
                    logger.error(
                        "Sync event pos=%d failed — stopping chain",
                        event.position,
                    )
                    sync_ok = False
                    break
        finally:
            async_failures = await self._finish_async(pending)
        # An async action that failed is a failed flow too (the run is reported failed)
        return sync_ok and not async_failures

    def sync_register_webhooks_for_events(
        self, events: List[ChainedJobEvent], job: ScheduledJob, skip: Collection[int] = ()
    ) -> None:
        """Sync wrapper to register persistent webhooks for SYNC chained events.

        Called from JobService.create_job / update_job (sync context).
        ``events`` is the full list of chained events of ``job``, SYNC and ASYNC: the step
        before a SYNC event can be ASYNC.  Those whose ID is in ``skip`` get no webhook.
        """
        if not any(_completion_webhook(*pair) for pair in _sync_events_with_preceding(events, job)):
            return
        try:
            _run_coroutine_blocking(
                lambda: self._register_webhooks_batch(events, job, skip),
                "Failed to register webhooks in thread",
            )
        except Exception as exc:
            logger.exception("Failed to register webhooks for events: %s", exc)

    def sync_refresh_webhooks_for_events(
        self, events: List[ChainedJobEvent], job: ScheduledJob, old_event_ids: Set[int]
    ) -> None:
        """Bring the webhooks of a chain in line with an edit: they depend on its events and on the task and pipeline of
        its job. ``old_event_ids`` are the events it had before.

        The webhooks a running chain listens for are left to its end.
        """
        with self._listeners_lock:
            busy = {event_id for event_id in old_event_ids if str(event_id) in self._active_listeners}
            if busy:
                self._refresh_after_run.setdefault(job.id, set()).update(busy)
        needed = {event.id for event, preceding in _sync_events_with_preceding(events, job)
                  if _completion_webhook(event, preceding)}
        self.sync_delete_webhooks_for_events(sorted(old_event_ids - needed - busy))
        self.sync_register_webhooks_for_events(events, job, skip=busy)

    async def _refresh_webhooks_after_run(self, job_id: int, old_event_ids: Set[int]) -> None:
        def refresh():
            from gluesync_scheduler.db.database import SessionLocal
            db = SessionLocal()
            try:
                # SQLite gives the ID of a deleted event again: by now it can be the one of another job.
                taken = db.query(ChainedJobEvent.id).filter(
                    ChainedJobEvent.id.in_(old_event_ids), ChainedJobEvent.parent_job_id != job_id)
                own_ids = old_event_ids - {event_id for (event_id,) in taken}
                job = db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
                if job:
                    events = db.query(ChainedJobEvent).filter(ChainedJobEvent.parent_job_id == job_id).all()
                    self.sync_refresh_webhooks_for_events(events, job, own_ids)
                else:
                    self.sync_delete_webhooks_for_events(sorted(own_ids))
            finally:
                db.close()

        try:
            await asyncio.to_thread(refresh)
        except Exception as exc:
            logger.exception("Failed to refresh the webhooks of job %d after its chain: %s", job_id, exc)

    def sync_delete_webhooks_for_events(self, event_ids: List[int]) -> None:
        """Sync wrapper to delete persistent webhooks for the given event IDs.

        Called from JobService.update_job / delete_job (sync context).
        """
        if not event_ids:
            return
        for event_id in event_ids:
            self._webhook_errors.pop(event_id, None)
        webhook_ids = [f"{_CHRONOS_WEBHOOK_PREFIX}{eid}" for eid in event_ids]
        try:
            _run_coroutine_blocking(
                lambda: self._delete_webhooks_batch(webhook_ids),
                "Failed to delete webhooks in thread",
            )
        except Exception as exc:
            logger.exception("Failed to delete webhooks for events %s: %s", event_ids, exc)

    def sync_delete_webhooks_for_job(self, job_id: int) -> None:
        """Sync wrapper to delete all persistent webhooks for a job's chained events.

        Called from JobService.delete_job (sync context).
        """
        try:
            from gluesync_scheduler.db.database import SessionLocal
            db = SessionLocal()
            try:
                events = db.query(ChainedJobEvent).filter(
                    ChainedJobEvent.parent_job_id == job_id
                ).all()
                event_ids = [e.id for e in events]
            finally:
                db.close()
            self.sync_delete_webhooks_for_events(event_ids)
        except Exception as exc:
            logger.exception("Failed to delete webhooks for job %d: %s", job_id, exc)

    # ------------------------------------------------------------------
    # Platform event trigger flow webhook management
    # ------------------------------------------------------------------

    def sync_register_platform_event_webhook(
        self, flow_id: int, platform_event: str
    ) -> None:
        """Register a persistent webhook in CoreHub for a platform event trigger flow.

        When the specified platform event fires in CoreHub, the webhook callback
        triggers Chronos to execute the flow's chained actions.
        """
        if not platform_event:
            return
        try:
            _run_coroutine_blocking(
                lambda: self._register_platform_event_webhook(flow_id, platform_event),
                "Failed to register platform event webhook in thread",
            )
        except Exception as exc:
            logger.exception("Failed to register platform event webhook for flow %d: %s", flow_id, exc)

    def sync_delete_platform_event_webhook(self, flow_id: int) -> None:
        """Delete the persistent webhook from CoreHub for a platform event trigger flow."""
        webhook_id = f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{flow_id}"
        try:
            _run_coroutine_blocking(
                lambda: self._delete_webhooks_batch([webhook_id]),
                "Failed to delete platform event webhook in thread",
            )
        except Exception as exc:
            logger.exception("Failed to delete platform event webhook for flow %d: %s", flow_id, exc)

    async def reregister_platform_event_webhooks(self) -> int:
        """Register again the webhook of every platform-event trigger flow (called at startup).

        Upserts by id, so it is idempotent; it brings webhooks registered by older versions
        (without the secret header, which callbacks now need) up to date.
        """
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import TriggerFlow
        db = SessionLocal()
        try:
            flows = [(f.id, f.platform_event) for f in db.query(TriggerFlow).filter(TriggerFlow.platform_event.isnot(None)).all()]
        finally:
            db.close()
        done = 0
        for flow_id, platform_event in flows:
            if platform_event and await self._register_platform_event_webhook(flow_id, platform_event):
                done += 1
        return done

    async def _register_platform_event_webhook(
        self, flow_id: int, platform_event: str
    ) -> Optional[str]:
        """Register a persistent webhook in CoreHub that listens for a platform event.

        When the event fires, CoreHub calls back to Chronos which then executes
        the trigger flow's chained actions.
        """
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.error("Cannot register platform event webhook — corehub URL unknown")
                return None

            # CoreHub expands {{chronos_address}} to the connected Chronos module.
            callback_url = _corehub_chronos_webhook_url("/api/webhooks/platform-event")
            webhook_id = f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{flow_id}"
            webhook_secret = _flow_webhook_secret(flow_id)
            if not webhook_secret:
                logger.error("Cannot register platform event webhook — flow %d not found", flow_id)
                return None

            new_webhook = {
                "id": webhook_id,
                "name": f"chronos-platform-event-{flow_id}",
                "webhookUrl": callback_url,
                "enabled": True,
                "enabledEvents": [platform_event],
                "pipelineFilter": [],
                "entityFilter": [],
                "groupFilter": [],
                "customHeaders": {
                    "X-Trigger-Flow-ID": str(flow_id),
                    "EXT_MODULE": "chronos",
                    PLATFORM_WEBHOOK_SECRET_HEADER: webhook_secret,
                },
                "skipTlsVerification": True,
                "retryConfig": {
                    "maxRetries": 0,
                    "initialDelayMs": 0,
                    "backoffMultiplier": 1.0,
                    "maxDelayMs": 0,
                },
            }

            def _on_failure(attempt: int, max_attempts: int, put_resp: requests.Response) -> None:
                logger.error(
                    "Failed to register platform event webhook (attempt %d/%d): HTTP %d — response: %s",
                    attempt, max_attempts, put_resp.status_code, put_resp.text[:300],
                )

            if await self._upsert_webhook_with_retry(new_webhook, corehub_url, _on_failure):
                logger.info("Registered platform event webhook %s for flow %d (event=%s)", webhook_id, flow_id, platform_event)
                return webhook_id
            return None
        except Exception as exc:
            logger.exception("Exception registering platform event webhook: %s", exc)
            return None

    async def _upsert_webhook_with_retry(self, new_webhook: dict, corehub_url: str, on_failure) -> bool:
        """Upsert ``new_webhook`` into CoreHub's webhook list (GET, replace by id, PUT).

        Tries up to 3 times under ``_webhook_list_lock``, calling
        ``on_failure(attempt, max_attempts, put_resp)`` after each rejected PUT.
        Returns True once a PUT succeeds.
        """
        config_endpoint = f"{corehub_url}/global-config/webhooks"
        auth_headers = _get_corehub_auth_headers()
        ssl_verify = _get_corehub_ssl_verify()
        webhook_id = new_webhook["id"]

        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            async with self._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                existing = (_json_list(get_resp) if get_resp.status_code == 200 else None) or []

                # Remove any existing webhook with the same id (idempotent upsert)
                updated = [w for w in existing if w.get("id") != webhook_id] + [new_webhook]
                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    return True
                on_failure(attempt, max_attempts, put_resp)

            if attempt < max_attempts:
                await asyncio.sleep(0.5 * attempt)

        return False

    async def _register_webhooks_batch(
        self, events: List[ChainedJobEvent], job: ScheduledJob, skip: Collection[int] = ()
    ) -> None:
        """Register the webhook of each SYNC event of ``job`` whose preceding step needs one."""
        for event, preceding in _sync_events_with_preceding(events, job):
            webhook = None if event.id in skip else _completion_webhook(event, preceding)
            if webhook and not await self._register_corehub_webhook(event, webhook):
                detail = self._webhook_errors.get(event.id, 'unknown error')
                logger.error(
                    "Could not register persistent webhook for event %d: %s",
                    event.id, detail,
                )

    async def _delete_webhooks_batch(self, webhook_ids: List[str]) -> None:
        """Delete multiple webhooks from CoreHub in a single GET-then-PUT cycle."""
        if not webhook_ids:
            return
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.warning("Cannot delete webhooks — corehub URL unknown")
                return

            config_endpoint = f"{corehub_url}/global-config/webhooks"
            auth_headers = _get_corehub_auth_headers()
            ssl_verify = _get_corehub_ssl_verify()

            ids_to_remove = set(webhook_ids)

            async with self._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                if get_resp.status_code != 200:
                    logger.warning("Cannot fetch webhook list for batch delete: HTTP %d", get_resp.status_code)
                    return

                existing = _json_list(get_resp)
                if existing is None:
                    return

                updated = [w for w in existing if w.get("id") not in ids_to_remove]
                if len(updated) == len(existing):
                    # Nothing to delete
                    return

                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    removed = len(existing) - len(updated)
                    logger.info("Batch deleted %d webhook(s) from corehub", removed)
                else:
                    logger.error(
                        "Failed to batch delete webhooks: HTTP %d — response: %s",
                        put_resp.status_code, put_resp.text[:300],
                    )
        except Exception as exc:
            logger.warning("Exception during batch webhook delete: %s", exc)

    def notify_webhook_received(self, correlation_key: str) -> bool:
        """Called by the webhook receiver endpoint.

        Returns True when the key was pending or buffered, False when unknown.
        Callbacks are only accepted when the correlation key is in the
        ``_active_listeners`` set — i.e. when a chain is actively executing
        and expecting this callback.  Callbacks outside the active window
        are rejected so that stale events (e.g. manual pipeline actions)
        are not consumed by the next scheduled chain run.
        """
        if correlation_key not in self._active_listeners:
            logger.info(
                "notify_webhook_received: rejected key %s — not in active listening window",
                correlation_key,
            )
            return False

        event = self._pending.get(correlation_key)
        if event is not None:
            event.set()
            logger.info("notify_webhook_received: signalled key %s", correlation_key)
            return True
        # Buffer for a waiter that hasn't started yet (within the active window)
        self._pre_arrival[correlation_key] = True
        logger.info("notify_webhook_received: buffered key %s (no waiter yet)", correlation_key)
        return True

    # ---------------------------------------------------------------------------
    # Internal helpers
    # ---------------------------------------------------------------------------

    async def _execute_event(self, event: ExecutableEvent) -> bool:
        """Execute a single ExecutableEvent by calling the Chronos internal pipeline API.

        Returns True on HTTP 2xx, False otherwise.
        """
        try:
            ssl_enabled = os.getenv("SSL_ENABLED", "False").lower() in ("true", "1", "t")
            proto = "https" if ssl_enabled else "http"
            host = os.getenv("SCHEDULER_INTERNAL_HOST", "localhost")
            port = int(os.getenv("PORT", "8000"))
            base_url = f"{proto}://{host}:{port}/api"

            action = _task_type_to_action(event.task_type)
            if action is None:
                logger.error("Unknown task_type %s for event id=%d", event.task_type, event.id)
                return False

            endpoint = f"{base_url}/pipelines/{pipeline_path_id(event.pipeline_id)}/{action}"
            payload = _event_payload(event)

            timeout = internal_http_timeout_seconds()
            if event.task_type == TaskType.PIPELINE_AUDIT_PURGE:
                from gluesync_scheduler.models.transactions_audit import purge_http_timeout_seconds
                timeout = max(timeout, purge_http_timeout_seconds())
            if event.task_type == TaskType.ENTITY_VALIDATE:
                timeout = max(
                    timeout,
                    validation_http_timeout_seconds(len(_parse_json_list(event.entity_ids))),
                )
            if event.task_type in REDO_TASK_TYPES:
                timeout = redo_http_timeout_seconds(_parse_json_list(event.entity_ids), _parse_json_list(event.group_ids))
            if event.task_type == TaskType.BRAIN_REINDEX:
                from gluesync_scheduler.models.brain_reindex import (
                    brain_reindex_http_timeout_seconds,
                )
                timeout = max(timeout, brain_reindex_http_timeout_seconds())
            ssl_skip = os.getenv("SSL_SKIP_VERIFY", "False").lower() in ("true", "1", "t")
            verify = not ssl_skip if ssl_enabled else True

            response = await asyncio.to_thread(
                requests.post,
                endpoint,
                json=payload,
                headers=internal_headers(),
                timeout=timeout,
                verify=verify,
            )
            if response.status_code in (200, 201, 202):
                logger.info("Event id=%d executed OK (HTTP %d)", event.id, response.status_code)
                return True
            else:
                body_preview = response.text[:200] if response.text else ""
                logger.error(
                    "Chained event %d failed: HTTP %d — response: %s",
                    event.id, response.status_code, body_preview,
                )
                return False
        except Exception as exc:
            logger.exception("Event id=%d raised exception: %s", event.id, exc)
            return False

    @staticmethod
    async def _wait_for_entities(step, deadline: float) -> None:
        """Wait until the snapshots of ``step`` are over and CDC runs; TimeoutError at most one poll interval after ``deadline``."""
        from gluesync_scheduler.core.play_pause import CoreHubRejected
        watch = _StepWatch(step)
        try:
            while True:
                # One poll can be several reads with retries. The last one starts at the deadline, so it gets an interval.
                poll_seconds = max(_STATUS_POLL_SECONDS, deadline - time.monotonic())
                try:
                    over = await asyncio.wait_for(asyncio.to_thread(watch.is_over), poll_seconds)
                except TimeoutError as exc:
                    # Its thread goes on and changes the watch, so what the watch saw is not told.
                    raise TimeoutError("Core Hub did not answer in time about its entities") from exc
                if over:
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(watch.describe())
                await asyncio.sleep(min(_STATUS_POLL_SECONDS, remaining))
        except CoreHubRejected as exc:
            raise PrecedingStepError(f"the end of the step before it cannot be read ({exc})") from exc
        except (KeyError, TypeError, AttributeError) as exc:
            logger.exception("Unexpected answer of Core Hub about pipeline %s", step.pipeline_id)
            raise PrecedingStepError(f"Core Hub's answer about the step before it was not understood ({exc!r})") from exc

    @staticmethod
    async def _wait_until_sent(sent: "asyncio.Task", timeout_seconds: int) -> None:
        """Wait for Core Hub's answer to an ASYNC step: before it, the entities still show what they did before the step."""
        done, _ = await asyncio.wait({sent}, timeout=timeout_seconds)
        if not done:
            raise TimeoutError("Core Hub has not answered it")
        if sent.exception() is not None or not sent.result():
            raise PrecedingStepError("the step before it failed")

    async def _wait_for_preceding_step(
        self, event: ChainedJobEvent, preceding, sent: Optional["asyncio.Task"]
    ) -> None:
        """Wait for the end of ``preceding``; raises PrecedingStepError when the event must not run."""
        needs_webhook = bool(_task_type_to_webhook_events(preceding.task_type))
        if not needs_webhook and preceding.task_type not in (*_WATCHED_TASK_TYPES, *_ANSWERED_TASK_TYPES):
            logger.info("Event %d does not wait: %s completes via HTTP", event.id, preceding.task_type)
            return
        timeout = event.webhook_timeout_seconds or 3600
        deadline = time.monotonic() + timeout
        logger.info("Event %d waits up to %d s for the end of %s on pipeline %s",
                    event.id, timeout, preceding.task_type, preceding.pipeline_id)
        try:
            if sent is not None:
                await self._wait_until_sent(sent, timeout)
            if preceding.task_type in _WATCHED_TASK_TYPES:
                await self._wait_for_entities(preceding, deadline)
            elif needs_webhook and not await self._wait_for_webhook(
                str(event.id), timeout_seconds=max(0, deadline - time.monotonic())
            ):
                error = self._webhook_errors.get(event.id)
                raise TimeoutError("Core Hub did not report the end of the maintenance"
                                   + (f"; its webhook was not registered: {error}" if error else ""))
        except TimeoutError as exc:
            chronos_metrics.record_chain_sync_wait_timeout()
            raise PrecedingStepError(f"the step before it did not end within {timeout} s: {exc}") from exc
        logger.info("%s on pipeline %s is over", preceding.task_type, preceding.pipeline_id)

    async def _execute_sync_event(
        self, event: ChainedJobEvent, db: Session, preceding, sent: Optional["asyncio.Task"] = None
    ) -> bool:
        """Wait for the end of the preceding step (the job or a chained event), then fire the event.

        ``sent`` is the task that sends the preceding step when that one is ASYNC. Raises PrecedingStepError.
        The active listening window is managed by ``execute_chain``.
        """
        correlation_key = str(event.id)
        try:
            await self._wait_for_preceding_step(event, preceding, sent)

            # Preceding step completed — now fire the actual task
            ok = await self._execute_chained_event(event, db)
            if not ok:
                return False

            return True
        finally:
            self._pending.pop(correlation_key, None)
            self._pre_arrival.pop(correlation_key, None)

    async def _register_corehub_webhook(
        self, event: ChainedJobEvent, new_webhook: Dict[str, Any]
    ) -> Optional[str]:
        """Register a persistent webhook configuration in the corehub.

        The webhook is keyed by the chained event's database ID and stays
        in CoreHub until the event is deleted or updated.
        Returns the webhook id on success, or None on failure.
        """
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                self._webhook_errors[event.id] = "CoreHub URL unknown"
                logger.error("Cannot register webhook — corehub URL unknown")
                return None

            webhook_id = new_webhook["id"]

            def _on_failure(attempt: int, max_attempts: int, put_resp: requests.Response) -> None:
                self._webhook_errors[event.id] = (
                    f"HTTP {put_resp.status_code}: {put_resp.text[:200]}"
                )
                logger.error(
                    "Failed to register corehub webhook (attempt %d/%d): HTTP %d — response: %s",
                    attempt, max_attempts, put_resp.status_code, put_resp.text[:300]
                )

            if await self._upsert_webhook_with_retry(new_webhook, corehub_url, _on_failure):
                self._webhook_errors.pop(event.id, None)
                logger.info("Registered corehub webhook %s for event %d", webhook_id, event.id)
                return webhook_id
            return None
        except Exception as exc:
            self._webhook_errors[event.id] = str(exc)
            logger.exception("Exception registering corehub webhook: %s", exc)
            return None

    async def _delete_corehub_webhook(self, webhook_config_id: str) -> None:
        """Remove the one-shot webhook from the corehub by rebuilding the list without it.

        Retried up to 3 times with exponential backoff to handle transient
        failures.  The GET-then-PUT cycle is protected by
        ``_webhook_list_lock`` to prevent concurrent mutations.
        """
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                corehub_url = _get_corehub_base()
                if not corehub_url:
                    return

                config_endpoint = f"{corehub_url}/global-config/webhooks"
                auth_headers = _get_corehub_auth_headers()
                ssl_verify = _get_corehub_ssl_verify()

                async with self._get_webhook_list_lock():
                    get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                    if get_resp.status_code != 200:
                        logger.warning(
                            "Cannot fetch webhook list for deletion (attempt %d/%d): HTTP %d",
                            attempt, max_attempts, get_resp.status_code,
                        )
                        if attempt < max_attempts:
                            await asyncio.sleep(0.5 * attempt)
                        continue

                    existing = _json_list(get_resp) or []
                    updated = [w for w in existing if w.get("id") != webhook_config_id]
                    put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                    if put_resp.status_code in _WEBHOOK_PUT_OK:
                        logger.info("Deleted corehub webhook %s", webhook_config_id)
                        return

                    logger.warning(
                        "Failed to delete corehub webhook %s (attempt %d/%d): HTTP %d",
                        webhook_config_id, attempt, max_attempts, put_resp.status_code,
                    )

            except Exception as exc:
                logger.warning(
                    "Exception deleting corehub webhook %s (attempt %d/%d): %s",
                    webhook_config_id, attempt, max_attempts, exc,
                )

            if attempt < max_attempts:
                await asyncio.sleep(0.5 * attempt)

        logger.error(
            "Could not delete corehub webhook %s after %d attempts — it may need manual cleanup",
            webhook_config_id, max_attempts,
        )

    @staticmethod
    def _stored_webhooks() -> tuple:
        """What the database asks for: the webhooks of the sync events, by ID, and the IDs of the platform event ones."""
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import TriggerFlow
        db = SessionLocal()
        try:
            chains: Dict[int, list] = {}
            for event in db.query(ChainedJobEvent).all():
                chains.setdefault(event.parent_job_id, []).append(event)
            expected = {}
            for job in db.query(ScheduledJob).filter(ScheduledJob.id.in_(list(chains))).all():
                webhooks = [_completion_webhook(*pair) for pair in _sync_events_with_preceding(chains[job.id], job)]
                expected.update({webhook["id"]: webhook for webhook in webhooks if webhook})
            flows = db.query(TriggerFlow).filter(TriggerFlow.platform_event.isnot(None)).all()
            return expected, {f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{f.id}" for f in flows}
        finally:
            db.close()

    @classmethod
    async def cleanup_stale_webhooks(cls) -> int:
        """Bring the webhooks of Chronos in CoreHub in line with the database.

        Called at startup.  Removes those whose event or trigger flow no longer exists, and those an older
        release registered for a sync event that waits for no webhook any more; replaces those that listen
        for something else than the step before their event; adds those that are missing, because Core Hub was away
        or Chronos stopped before it could register them.
        Returns the number of webhooks removed, replaced or added.
        """
        changed = 0
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.warning("Cannot cleanup stale webhooks — corehub URL unknown")
                return 0

            config_endpoint = f"{corehub_url}/global-config/webhooks"
            auth_headers = _get_corehub_auth_headers()
            ssl_verify = _get_corehub_ssl_verify()

            async with chain_execution_service._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                if get_resp.status_code != 200:
                    logger.warning("Cannot fetch webhook list for cleanup: HTTP %d", get_resp.status_code)
                    return 0

                existing = _json_list(get_resp)
                if existing is None:
                    return 0

                # Read after the list, so that an edit made while Core Hub answered is not undone.
                expected, valid_platform_ids = cls._stored_webhooks()

                # Find chronos webhooks that nothing waits for, or that listen for the wrong step
                chronos_prefixes = (_CHRONOS_WEBHOOK_PREFIX, _CHRONOS_PLATFORM_WEBHOOK_PREFIX)
                chronos_webhooks = [
                    w for w in existing
                    if str(w.get("id", "")).startswith(chronos_prefixes)
                ]
                orphans = [
                    w for w in chronos_webhooks
                    if w.get("id") not in valid_platform_ids
                    and not (w.get("id") in expected and _listens_for_the_same(w, expected[w["id"]]))
                ]

                known_ids = {w.get("id") for w in existing}
                missing = [webhook for webhook_id, webhook in expected.items() if webhook_id not in known_ids]

                if not orphans and not missing:
                    logger.info("No stale chronos webhooks found in corehub (%d valid)", len(chronos_webhooks))
                    return 0

                orphan_ids = {w.get("id") for w in orphans}
                updated = [w for w in existing if w.get("id") not in orphan_ids]
                updated += [expected[webhook_id] for webhook_id in orphan_ids if webhook_id in expected] + missing
                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    changed = len(orphans) + len(missing)
                    for webhook in expected.values():
                        cls._webhook_errors.pop(int(webhook["customHeaders"]["X-Event-ID"]), None)
                    logger.info("Removed, replaced or added %d chronos webhook(s) in corehub", changed)
                else:
                    logger.error(
                        "Failed to cleanup stale webhooks: HTTP %d — response: %s",
                        put_resp.status_code, put_resp.text[:300],
                    )
        except Exception as exc:
            logger.warning("Exception during stale webhook cleanup: %s", exc)

        return changed

    async def _wait_for_webhook(self, correlation_key: str, timeout_seconds: int = 3600) -> bool:
        """Block until ``notify_webhook_received`` signals this key, or timeout.

        Checks the pre-arrival buffer first — if the callback already arrived
        before this wait started, returns immediately.
        Uses threading.Event because the chain runs in a separate thread with
        its own event loop, while notify_webhook_received is called from the
        main FastAPI event loop.
        """
        # Check pre-arrival buffer first
        if self._pre_arrival.pop(correlation_key, False):
            logger.info("_wait_for_webhook: consumed pre-arrival callback for key %s", correlation_key)
            return True

        ev = threading.Event()
        self._pending[correlation_key] = ev
        try:
            # Poll the threading.Event in a non-blocking way via run_in_executor
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(
                None,
                lambda: ev.wait(timeout=float(timeout_seconds)),
            )
            if result:
                logger.info("_wait_for_webhook: received signal for key %s", correlation_key)
                return True
            else:
                logger.warning("_wait_for_webhook: timed out waiting for key %s", correlation_key)
                return False
        finally:
            self._pending.pop(correlation_key, None)


    # Backward-compat alias used by existing tests and any callers that
    # reference the old name directly.
    async def _execute_chained_event(self, event, db=None) -> bool:  # type: ignore[override]
        """Deprecated alias for _execute_event; db parameter is ignored."""
        if isinstance(event, ExecutableEvent):
            return await self._execute_event(event)
        return await self._execute_event(ExecutableEvent.from_chained(event))


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

chain_execution_service = ChainExecutionService()


# ---------------------------------------------------------------------------
# Private utilities
# ---------------------------------------------------------------------------

def _task_type_to_action(task_type: TaskType) -> Optional[str]:
    """Map a TaskType to the Chronos internal pipeline-API action path segment."""
    mapping = {
        TaskType.ENTITY_START: "play",
        TaskType.PIPELINE_START: "play",
        TaskType.GROUP_START: "start-group",
        TaskType.ENTITY_STOP: "pause",
        TaskType.PIPELINE_STOP: "pause",
        TaskType.GROUP_STOP: "stop-group",
        TaskType.ENTITY_SNAPSHOT: "one-time-snapshot",
        TaskType.PIPELINE_SNAPSHOT: "one-time-snapshot",
        TaskType.GROUP_SNAPSHOT: "one-time-snapshot-group",
        TaskType.ENTITY_REDO: "redo",
        TaskType.PIPELINE_REDO: "redo",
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
    return mapping.get(task_type)


def _event_payload(event: ExecutableEvent) -> dict:
    from gluesync_scheduler.models.transactions_audit import audit_purge_internal_payload

    """Build the Chronos internal pipeline-API payload for an executable event."""
    if event.task_type == TaskType.QUERY_STUDIO:
        return query_studio_http_payload(event)
    if event.task_type == TaskType.AI_AGENT_RUN:
        wait = event.execution_mode == ExecutionMode.SYNC
        return ai_agent_run_http_payload(event, wait=wait)
    if event.task_type == TaskType.ENTITY_VALIDATE:
        return entity_validation_http_payload(event, _parse_json_list(event.entity_ids))
    if event.task_type == TaskType.VISUALIZE_REFRESH:
        return visualize_internal_payload(event)
    if event.task_type == TaskType.CORE_HUB_BACKUP:
        return corehub_backup_chain_payload(event)
    if event.task_type == TaskType.PIPELINE_AUDIT_PURGE:
        return audit_purge_internal_payload(event.audit_older_than_days, _parse_json_list(event.entity_ids))
    payload: dict = {}
    entity_ids = _parse_json_list(event.entity_ids)
    group_ids = _parse_json_list(event.group_ids)
    if entity_ids:
        payload["entity_ids"] = entity_ids
    if group_ids and event.task_type in (
        TaskType.GROUP_REDO, TaskType.GROUP_START,
        TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT,
        TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP,
    ):
        payload["group_ids"] = group_ids
    if event.with_snapshot:
        payload["with_snapshot"] = True
    if event.snapshot_write_method:
        payload["snapshot_write_method"] = event.snapshot_write_method
    return payload


def _parse_json_list(value) -> list:
    if not value:
        return []
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    except (json.JSONDecodeError, TypeError):
        return []
