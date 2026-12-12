# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
Chronos run events and the loop guard (GS-1495).

Builds the run of a schedule or a trigger flow, reports its lifecycle to Core Hub through
core/run_reporter.py and keeps Chronos's own events (gluesync.chronos.*) from firing trigger flows.

What counts as missed: a schedule fire time that passed without the job running.
- Startup catch-up (Chronos was down, or a disaster-recovery standby took over): the latest missed fire
  of each job within MISFIRE_GRACE_SECONDS (any age for pipeline_exit_maintenance) is replayed once;
  it is reported missed with catchUp true and ranAt the replay time, then started and completed or
  failed under the same runId.
- A missed fire older than that window is skipped: missed with catchUp false and ranAt null.
- While Chronos runs, a fire that APScheduler could not start within MISFIRE_GRACE_SECONDS (an event
  loop or host stalled for over an hour) is skipped the same way.
Several missed fires of one job coalesce into its latest one, so a long outage gives one event per job.
"""

import json
import logging
import re
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from gluesync_scheduler.core import run_context
from gluesync_scheduler.core.run_context import RunContext
from gluesync_scheduler.core.run_reporter import reporter

logger = logging.getLogger(__name__)

EVENT_STARTED = "started"
EVENT_COMPLETED = "completed"
EVENT_FAILED = "failed"
EVENT_MISSED = "missed"

OUTCOME_SUCCESS = "success"
OUTCOME_FAILURE = "failure"

CHRONOS_EVENT_TYPE_PREFIX = "gluesync.chronos."
# Core Hub's enum name of the same types (NotificationEventType), as platform_event stores them
CHRONOS_EVENT_NAME_PREFIX = "CHRONOS_"

# error and coreHubReason reach external webhooks and email: short, with credentials masked
_MAX_REASON_LENGTH = 300
_REDACTIONS = (
    (re.compile(r"\bBearer\s+\S+", re.IGNORECASE), "Bearer [redacted]"),
    (re.compile(r"\beyJ[\w-]+\.[\w-]+(?:\.[\w-]*)?"), "[redacted]"),
)
_SECRET_NAME_PARTS = ("pass", "pwd", "secret", "token", "key")
_MAY_STILL_APPLY = "may still be applied"

# Trigger flow sources (TriggerFlowService.fire) to the trigger kind of the contract
_SOURCE_TO_TRIGGER = {
    "manual": run_context.TRIGGER_MANUAL,
    "webhook": run_context.TRIGGER_WEBHOOK,
    "http": run_context.TRIGGER_WEBHOOK,
    "platform_event": run_context.TRIGGER_PLATFORM_EVENT,
}


def iso_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _id_items(raw) -> List[str]:
    if raw is None or raw == "":
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return [raw]
    if not isinstance(raw, (list, tuple)):
        return []
    return [str(item) for item in raw if item is not None and str(item) != ""]


def _id_list(raw) -> Tuple[str, ...]:
    return tuple(_id_items(raw))


def _task_type_text(task_type) -> str:
    return str(getattr(task_type, "value", task_type) or "")


# ---------------------------------------------------------------------------
# Loop guard
# ---------------------------------------------------------------------------

def is_chronos_platform_event(event_type: Optional[str]) -> bool:
    """True for a Chronos event type, as a CloudEvents type or as Core Hub's enum name."""
    text = str(event_type or "").strip()
    return (
        text.lower().startswith(CHRONOS_EVENT_TYPE_PREFIX)
        or text.lower() == CHRONOS_EVENT_TYPE_PREFIX.rstrip(".")
        or text.upper().startswith(CHRONOS_EVENT_NAME_PREFIX)
    )


def _initiator_via(payload: Dict[str, Any]) -> Dict[str, Any]:
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    initiator = payload.get("initiator") or data.get("initiator")
    if not isinstance(initiator, dict):
        return {}
    via = initiator.get("via")
    return via if isinstance(via, dict) else {}


def platform_event_skip_reason(flow_id: int, payload: Optional[Dict[str, Any]]) -> Optional[str]:
    """Why a platform event must not fire flow_id (a Chronos event, or one this flow caused), else None."""
    if not isinstance(payload, dict):
        return None
    event_type = payload.get("type") or payload.get("eventType")
    if is_chronos_platform_event(event_type):
        return f"event {event_type} is a Chronos event and never fires a trigger flow"
    trigger_id = _initiator_via(payload).get("triggerId")
    if trigger_id is not None and str(trigger_id) == str(flow_id):
        return f"event {event_type} was caused by trigger flow {flow_id} itself"
    return None


# Cross-flow loop guard: a platform-event run caused by one of our runs is one hop deeper; past the cap
# (Core Hub's own causation cap) the flow does not fire. Lineage lives in memory, bounded in size and age.
MAX_CAUSATION_DEPTH = 3
_LINEAGE_MAX_RUNS = 5000
_LINEAGE_TTL_SECONDS = 3600.0
_run_depths: "OrderedDict[str, Tuple[int, float]]" = OrderedDict()
_run_depths_lock = threading.Lock()


def remember_run_depth(run_id: str, depth: int, now: Optional[float] = None) -> None:
    now = time.monotonic() if now is None else now
    with _run_depths_lock:
        _run_depths[run_id] = (depth, now)
        _run_depths.move_to_end(run_id)
        while len(_run_depths) > _LINEAGE_MAX_RUNS:
            _run_depths.popitem(last=False)


def _known_run_depth(run_id: str, now: float) -> int:
    with _run_depths_lock:
        entry = _run_depths.get(run_id)
        if entry is None:
            return 0
        if now - entry[1] > _LINEAGE_TTL_SECONDS:
            del _run_depths[run_id]
            return 0
        return entry[0]


def causation_depth(payload: Optional[Dict[str, Any]], now: Optional[float] = None) -> int:
    """Depth of the run this event would start: 0 without a Chronos initiator, else its run's depth + 1."""
    if not isinstance(payload, dict):
        return 0
    run_id = _initiator_via(payload).get("runId")
    if not run_id:
        return 0
    return _known_run_depth(str(run_id), time.monotonic() if now is None else now) + 1


def causation_depth_skip_reason(payload: Optional[Dict[str, Any]]) -> Optional[str]:
    depth = causation_depth(payload)
    if depth > MAX_CAUSATION_DEPTH:
        return f"it would be hop {depth} of a chain of Chronos runs (at most {MAX_CAUSATION_DEPTH})"
    return None


def caused_by_event_id(payload: Optional[Dict[str, Any]]) -> Optional[str]:
    """The CloudEvents id of the platform event that fired a flow."""
    if not isinstance(payload, dict):
        return None
    event_id = payload.get("id")
    return str(event_id) if event_id not in (None, "") else None


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------

def context_for_job(job, manual: bool = False, run_id: Optional[str] = None,
                    catch_up_due_at: Optional[datetime] = None) -> RunContext:
    return RunContext(
        run_id=run_id or run_context.new_run_id(),
        kind=run_context.KIND_SCHEDULE,
        trigger=run_context.TRIGGER_MANUAL if manual else run_context.TRIGGER_SCHEDULE,
        schedule_id=str(job.id),
        schedule_name=getattr(job, "name", None),
        task_type=_task_type_text(getattr(job, "task_type", None)),
        pipeline_id=getattr(job, "pipeline_id", None) or None,
        group_ids=_id_list(getattr(job, "group_ids", None)),
        entity_ids=_id_list(getattr(job, "entity_ids", None)),
        catch_up_due_at=catch_up_due_at,
    )


def context_for_job_run(job, manual: bool) -> RunContext:
    """The run of job: the catch-up run already set for it (same runId), else a new one."""
    pending = run_context.current()
    if pending is not None and pending.schedule_id == str(job.id) and pending.kind == run_context.KIND_SCHEDULE:
        return context_for_job(job, manual, run_id=pending.run_id, catch_up_due_at=pending.catch_up_due_at)
    return context_for_job(job, manual)


def catch_up_placeholder(job_id: int, due_at: datetime) -> RunContext:
    """Set by the startup catch-up before it runs the job; run_job completes it from the job row."""
    return RunContext(
        run_id=run_context.new_run_id(),
        kind=run_context.KIND_SCHEDULE,
        trigger=run_context.TRIGGER_SCHEDULE,
        schedule_id=str(job_id),
        catch_up_due_at=due_at,
    )


def context_for_flow(flow, source: str, events: Iterable[Any],
                     event_payload: Optional[Dict[str, Any]] = None) -> RunContext:
    events = list(events)
    task_types: List[str] = []
    group_ids: List[str] = []
    entity_ids: List[str] = []
    for event in events:
        text = _task_type_text(getattr(event, "task_type", None))
        if text and text not in task_types:
            task_types.append(text)
        group_ids.extend(g for g in _id_list(getattr(event, "group_ids", None)) if g not in group_ids)
        entity_ids.extend(e for e in _id_list(getattr(event, "entity_ids", None)) if e not in entity_ids)
    pipeline_id = next((getattr(e, "pipeline_id", None) for e in events if getattr(e, "pipeline_id", None)), None)
    trigger = _SOURCE_TO_TRIGGER.get(source, run_context.TRIGGER_WEBHOOK)
    ctx = RunContext(
        run_id=run_context.new_run_id(),
        kind=run_context.KIND_EVENT,
        trigger=trigger,
        trigger_id=str(flow.id),
        trigger_name=getattr(flow, "name", None),
        # A flow runs its actions in order: the task types, comma-separated, in that order
        task_type=",".join(task_types),
        pipeline_id=pipeline_id,
        group_ids=tuple(group_ids),
        entity_ids=tuple(entity_ids),
        caused_by_event_id=caused_by_event_id(event_payload) if trigger == run_context.TRIGGER_PLATFORM_EVENT else None,
    )
    if trigger == run_context.TRIGGER_PLATFORM_EVENT:
        # The lineage of the cross-flow loop guard: an event of this run starts a run one hop deeper
        remember_run_depth(ctx.run_id, causation_depth(event_payload))
    return ctx


def run_body(ctx: RunContext) -> Dict[str, Any]:
    target: Dict[str, Any] = {"groupIds": list(ctx.group_ids), "entityIds": list(ctx.entity_ids)}
    if ctx.pipeline_id:
        target = {"pipelineId": str(ctx.pipeline_id), **target}
    run: Dict[str, Any] = {"runId": ctx.run_id, "kind": ctx.kind}
    if ctx.schedule_id:
        run["scheduleId"] = ctx.schedule_id
    if ctx.trigger_id:
        run["triggerId"] = ctx.trigger_id
    run.update({"name": ctx.name, "trigger": ctx.trigger, "taskType": ctx.task_type, "target": target})
    return run


def build_event(event: str, ctx: RunContext, fields: Optional[Dict[str, Any]] = None,
                occurred_at: Optional[datetime] = None) -> Dict[str, Any]:
    """The run-events body: absent optional keys are left out; only a missed run's ranAt may be null."""
    body: Dict[str, Any] = {"event": event, "run": run_body(ctx)}
    if ctx.caused_by_event_id:
        body["causedByEventId"] = ctx.caused_by_event_id
    for key, value in (fields or {}).items():
        if value is not None or (event == EVENT_MISSED and key == "ranAt"):
            body[key] = value
    body["occurredAt"] = iso_utc(occurred_at or datetime.now(timezone.utc))
    return body


def report_started(ctx: RunContext) -> None:
    reporter.report(build_event(EVENT_STARTED, ctx))


def _is_secret_name(name: str) -> bool:
    lowered = name.lower()
    return any(part in lowered for part in _SECRET_NAME_PARTS)


def _mask_secret_values(words: List[str]) -> List[str]:
    """token=abc, password:abc and "password: abc" keep the name and lose the value."""
    masked: List[str] = []
    hide_next = False
    for word in words:
        if hide_next:
            masked.append("[redacted]")
            hide_next = False
            continue
        name, separator, rest = word.partition("=") if "=" in word else word.partition(":")
        if separator and _is_secret_name(name):
            hide_next = not rest
            word = f"{name}{separator}[redacted]" if rest else word
        masked.append(word)
    return masked


def short_reason(text: Optional[str]) -> Optional[str]:
    """A reason fit for a webhook or an email: token-like values masked, at most 300 characters."""
    if not text:
        return None
    value = str(text)
    for pattern, replacement in _REDACTIONS:
        value = pattern.sub(replacement, value)
    value = " ".join(_mask_secret_values(value.split()))
    if len(value) > _MAX_REASON_LENGTH:
        value = value[:_MAX_REASON_LENGTH - 1] + "…"
    return value


def _failure_fields(message: Optional[str], core_hub_reason: Optional[str], core_hub_status: Optional[int],
                    may_still_apply: Optional[bool]) -> Dict[str, Any]:
    text = str(message or "Run failed")
    if may_still_apply is None:
        may_still_apply = _MAY_STILL_APPLY in text.lower()
    return {
        "error": short_reason(text),
        "coreHubReason": short_reason(core_hub_reason),
        "coreHubStatus": core_hub_status,
        "mayStillApply": may_still_apply,
    }


def report_finished(ctx: RunContext, success: bool, duration_ms: int, message: Optional[str] = None,
                    core_hub_reason: Optional[str] = None, core_hub_status: Optional[int] = None,
                    may_still_apply: Optional[bool] = None) -> None:
    fields: Dict[str, Any] = {
        "outcome": OUTCOME_SUCCESS if success else OUTCOME_FAILURE,
        "durationMs": max(int(duration_ms), 0),
    }
    if not success:
        fields.update(_failure_fields(message, core_hub_reason, core_hub_status, may_still_apply))
    reporter.report(build_event(EVENT_COMPLETED if success else EVENT_FAILED, ctx, fields))


def report_chain_finished(ctx: RunContext, timer: "RunTimer", chain_result: Optional[Dict[str, Any]] = None,
                          error: Optional[BaseException] = None) -> None:
    """The finished event of a schedule run whose job succeeded, sent once its chained events are done."""
    if error is not None:
        report_finished(ctx, False, timer.elapsed_ms(), f"Chained events failed: {error}")
        return
    result = chain_result if isinstance(chain_result, dict) else {}
    if result.get("success", True):
        report_finished(ctx, True, timer.elapsed_ms())
        return
    errors = "; ".join(str(item) for item in result.get("errors") or []) or "one or more chained events failed"
    report_finished(ctx, False, timer.elapsed_ms(), f"Chained events failed: {errors}")


def report_missed(ctx: RunContext, due_at: datetime, ran_at: Optional[datetime], catch_up: bool,
                  now: Optional[datetime] = None) -> None:
    now = now or datetime.now(timezone.utc)
    late_from = ran_at or now
    due_utc = due_at if due_at.tzinfo else due_at.replace(tzinfo=timezone.utc)
    late_utc = late_from if late_from.tzinfo else late_from.replace(tzinfo=timezone.utc)
    fields = {
        "dueAt": iso_utc(due_at),
        "ranAt": iso_utc(ran_at) if ran_at else None,
        "lateBySeconds": max(int((late_utc - due_utc).total_seconds()), 0),
        "catchUp": catch_up,
    }
    reporter.report(build_event(EVENT_MISSED, ctx, fields, occurred_at=now))


def report_skipped_runs(jobs: Iterable[Any], skipped: Iterable[Any], now: Optional[datetime] = None) -> None:
    """Missed (catchUp false, ranAt null) for each startup miss beyond the catch-up window."""
    by_id = {job.id: job for job in jobs}
    for run in skipped:
        job = by_id.get(run.job_id)
        if job is not None:
            report_missed(context_for_job(job), run.fire_time, None, False, now=now)


def report_missed_fire(job_id: int, due_at: datetime) -> None:
    """Missed for a fire APScheduler skipped while Chronos ran; the job is read on the delivery thread."""

    def _build():
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import ScheduledJob

        db = SessionLocal()
        try:
            job = db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
            if job is None:
                return None
            ctx = context_for_job(job)
        finally:
            db.close()
        now = datetime.now(timezone.utc)
        due_utc = due_at if due_at.tzinfo else due_at.replace(tzinfo=timezone.utc)
        return build_event(EVENT_MISSED, ctx, {
            "dueAt": iso_utc(due_utc),
            "ranAt": None,
            "lateBySeconds": max(int((now - due_utc).total_seconds()), 0),
            "catchUp": False,
        }, occurred_at=now)

    reporter.report(_build)


class RunTimer:
    """Wall and monotonic start of a run: durationMs, and the 'since' of recent_core_hub_error."""

    def __init__(self):
        self.wall = time.time()
        self._start = time.monotonic()

    def elapsed_ms(self) -> int:
        return int((time.monotonic() - self._start) * 1000)
