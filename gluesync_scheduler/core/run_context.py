# This file is part of Gluesync Chronos module (aka Chronos).
# Gluesync Chronos module (aka Chronos) is dual-licensed under the GNU General Public License v3
# and the MOLO17 Commercial License. See the accompanying LICENSE files or contact info@molo17.com.
# Copyright (C) 2026 MOLO17. All rights reserved.

"""
The Chronos run a Core Hub call belongs to (GS-1495).

Every Core Hub command Chronos sends while a run is in progress carries the initiator headers below,
so that Core Hub can tell a Chronos action from a manual one and fill the 'initiator' field of the
events it emits. The run lives in a context variable: it follows the code of the run across awaits,
asyncio.to_thread and new tasks, and crosses the internal HTTP hop to /api/pipelines/* as the same
headers (internal_headers sends them, verify_localhost adopts them back).
"""

import contextvars
import functools
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Dict, Mapping, Optional, Tuple
from urllib.parse import quote, unquote

INITIATOR_TYPE_HEADER = "X-Gluesync-Initiator-Type"
TRIGGER_KIND_HEADER = "X-Gluesync-Chronos-Trigger-Kind"
SCHEDULE_ID_HEADER = "X-Gluesync-Chronos-Schedule-Id"
SCHEDULE_NAME_HEADER = "X-Gluesync-Chronos-Schedule-Name"
TRIGGER_ID_HEADER = "X-Gluesync-Chronos-Trigger-Id"
TRIGGER_NAME_HEADER = "X-Gluesync-Chronos-Trigger-Name"
RUN_ID_HEADER = "X-Gluesync-Chronos-Run-Id"
INITIATOR_TYPE = "chronos"

KIND_SCHEDULE = "schedule"
KIND_EVENT = "event"

TRIGGER_SCHEDULE = "schedule"
TRIGGER_MANUAL = "manual"
TRIGGER_WEBHOOK = "webhook"
TRIGGER_PLATFORM_EVENT = "platform_event"
TRIGGER_CHAIN = "chain"
TRIGGER_KINDS = frozenset(
    {TRIGGER_SCHEDULE, TRIGGER_MANUAL, TRIGGER_WEBHOOK, TRIGGER_PLATFORM_EVENT, TRIGGER_CHAIN}
)

# A header value adopted from the internal hop is our own, but stays bounded and printable
_MAX_ADOPTED_LENGTH = 1024


@dataclass(frozen=True)
class RunContext:
    """One run of a schedule (kind 'schedule') or of a trigger flow (kind 'event')."""

    run_id: str
    kind: str
    trigger: str
    schedule_id: Optional[str] = None
    schedule_name: Optional[str] = None
    trigger_id: Optional[str] = None
    trigger_name: Optional[str] = None
    task_type: str = ""
    pipeline_id: Optional[str] = None
    group_ids: Tuple[str, ...] = ()
    entity_ids: Tuple[str, ...] = ()
    caused_by_event_id: Optional[str] = None
    # Set by the startup catch-up: the fire time this run replays
    catch_up_due_at: Optional[datetime] = None

    @property
    def name(self) -> str:
        """The schedule name for a schedule run, the trigger name for an event run."""
        value = self.schedule_name if self.kind == KIND_SCHEDULE else self.trigger_name
        return value or ""

    def as_chain(self) -> "RunContext":
        """The same run, for the chained events that follow its main action."""
        return replace(self, trigger=TRIGGER_CHAIN, catch_up_due_at=None)


def new_run_id() -> str:
    return str(uuid.uuid4())


_current: contextvars.ContextVar[Optional[RunContext]] = contextvars.ContextVar(
    "chronos_run_context", default=None
)


def current() -> Optional[RunContext]:
    return _current.get()


def set_current(ctx: Optional[RunContext]) -> None:
    """Set the run for the rest of the current context (a request task)."""
    _current.set(ctx)


@contextmanager
def use(ctx: Optional[RunContext]):
    """Run the block as part of ctx."""
    token = _current.set(ctx)
    try:
        yield ctx
    finally:
        _current.reset(token)


def run_with(ctx: Optional[RunContext], func, *args):
    """Call func(*args) as part of ctx (for a worker thread, which starts with no context)."""
    with use(ctx):
        return func(*args)


def bound(func, *args):
    """func bound to a copy of the caller's context, for loop.run_in_executor (which copies none)."""
    return functools.partial(contextvars.copy_context().run, func, *args)


def _text(value) -> Optional[str]:
    if value is None:
        return None
    text = str(value)
    return text or None


def _encode_name(value) -> Optional[str]:
    text = _text(value)
    # RFC 3986 percent-encoding of the UTF-8 bytes: header values must be ASCII
    return quote(text, safe="") if text else None


def initiator_headers(ctx: Optional[RunContext] = None) -> Dict[str, str]:
    """The initiator headers of ctx (default: the current run); empty outside a run."""
    ctx = ctx if ctx is not None else current()
    if ctx is None:
        return {}
    values = (
        (INITIATOR_TYPE_HEADER, INITIATOR_TYPE),
        (TRIGGER_KIND_HEADER, _text(ctx.trigger)),
        (SCHEDULE_ID_HEADER, _text(ctx.schedule_id)),
        (SCHEDULE_NAME_HEADER, _encode_name(ctx.schedule_name)),
        (TRIGGER_ID_HEADER, _text(ctx.trigger_id)),
        (TRIGGER_NAME_HEADER, _encode_name(ctx.trigger_name)),
        (RUN_ID_HEADER, _text(ctx.run_id)),
    )
    # An absent value is left out, never sent empty
    return {name: value for name, value in values if value}


def _adopted(headers: Mapping[str, str], name: str) -> Optional[str]:
    value = headers.get(name)
    if not value or len(value) > _MAX_ADOPTED_LENGTH or not value.isprintable():
        return None
    return value


def context_from_headers(headers: Mapping[str, str]) -> Optional[RunContext]:
    """The run the initiator headers describe, or None. Only for callers that proved they are Chronos."""
    if _adopted(headers, INITIATOR_TYPE_HEADER) != INITIATOR_TYPE:
        return None
    run_id = _adopted(headers, RUN_ID_HEADER)
    trigger = _adopted(headers, TRIGGER_KIND_HEADER)
    if not run_id or trigger not in TRIGGER_KINDS:
        return None
    schedule_id = _adopted(headers, SCHEDULE_ID_HEADER)
    trigger_id = _adopted(headers, TRIGGER_ID_HEADER)
    schedule_name = _adopted(headers, SCHEDULE_NAME_HEADER)
    trigger_name = _adopted(headers, TRIGGER_NAME_HEADER)
    return RunContext(
        run_id=run_id,
        kind=KIND_EVENT if trigger_id and not schedule_id else KIND_SCHEDULE,
        trigger=trigger,
        schedule_id=schedule_id,
        schedule_name=unquote(schedule_name) if schedule_name else None,
        trigger_id=trigger_id,
        trigger_name=unquote(trigger_name) if trigger_name else None,
    )


CHRONOS_EVENT_TYPE_PREFIX = "gluesync.chronos."
# Core Hub's enum name of the same types (NotificationEventType), as platform_event stores them
CHRONOS_EVENT_NAME_PREFIX = "CHRONOS_"


def is_chronos_platform_event(event_type: Optional[str]) -> bool:
    """True for a Chronos event type, as a CloudEvents type or as Core Hub's enum name."""
    text = str(event_type or "").strip()
    return (
        text.lower().startswith(CHRONOS_EVENT_TYPE_PREFIX)
        or text.lower() == CHRONOS_EVENT_TYPE_PREFIX.rstrip(".")
        or text.upper().startswith(CHRONOS_EVENT_NAME_PREFIX)
    )
