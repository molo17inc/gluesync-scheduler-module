#!/usr/bin/env python3
"""
 * This file is part of Gluesync Scheduler Module (aka Chronos).
 *
 * Copyright (C) 2025 MOLO17. All rights reserved.

Helpers for the ``entity_validate`` task type: Chronos asks the CoreHub
Validator (data comparison) to compare an entity between source and target,
optionally reconciling the target when differences are found.
"""

import os
from typing import Any, Dict, Iterable, List, Optional

VALIDATION_RECONCILE = "validation_reconcile"
VALIDATION_MODE = "validation_mode"

# What a scheduled validation compares (GS-1564). ``full`` is what every job did before the
# field existed, so it is the default of the column and of a request that leaves it out.
VALIDATION_MODE_FULL = "full"
VALIDATION_MODE_COUNT_ONLY = "count_only"
VALIDATION_MODE_SAVED_SETTINGS = "saved_settings"
VALIDATION_MODES = (VALIDATION_MODE_FULL, VALIDATION_MODE_COUNT_ONLY, VALIDATION_MODE_SAVED_SETTINGS)

# Core Hub `GET /data-comparison/settings`, and the fields of the saved settings a run request takes.
VALIDATION_SETTINGS_PATH = "/data-comparison/settings"
_SAVED_SETTINGS_RUN_FIELDS = ("comparisonKey", "columns", "columnMapping", "options")
_WHERE_CONDITIONS = ("whereConditionSource", "whereConditionTarget")

# Statuses reported by CoreHub `GET /data-comparison/runs/{jobId}`.
VALIDATION_TERMINAL_STATUSES = {"COMPLETED", "COMPLETED_WITH_WARNINGS", "FAILED", "CANCELLED"}
VALIDATION_FAILURE_STATUSES = {"FAILED", "CANCELLED"}

_DEFAULT_TIMEOUT_SECONDS = 3600
_DEFAULT_POLL_SECONDS = 2
_HTTP_TIMEOUT_MARGIN_SECONDS = 30


def validation_timeout_seconds() -> int:
    """How long Chronos waits for a single validation run to reach a terminal status."""
    raw = os.getenv("SCHEDULER_VALIDATION_TIMEOUT_SECONDS", str(_DEFAULT_TIMEOUT_SECONDS))
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return _DEFAULT_TIMEOUT_SECONDS
    return value if value > 0 else _DEFAULT_TIMEOUT_SECONDS


def validation_poll_seconds() -> float:
    raw = os.getenv("SCHEDULER_VALIDATION_POLL_SECONDS", str(_DEFAULT_POLL_SECONDS))
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(_DEFAULT_POLL_SECONDS)
    return value if value > 0 else float(_DEFAULT_POLL_SECONDS)


def validation_http_timeout_seconds(entity_count: int = 1) -> int:
    """Internal HTTP timeout for a validate call: the router blocks until every
    entity has been validated, so the caller must outlive the poll deadline."""
    count = max(1, int(entity_count or 1))
    return validation_timeout_seconds() * count + _HTTP_TIMEOUT_MARGIN_SECONDS


def require_entity_validation_fields(task_type, entity_ids) -> None:
    """Validate ENTITY_VALIDATE fields. No-op for other task types."""
    from gluesync_scheduler.models.models import TaskType

    if task_type != TaskType.ENTITY_VALIDATE:
        return
    ids = _coerce_id_list(entity_ids)
    if not ids:
        raise ValueError("entity_validate requires at least one entity_id")


def coerce_validation_mode(value: Any) -> str:
    """A stored or requested validation mode; null or blank is ``full``, an unknown one raises."""
    if value is None:
        return VALIDATION_MODE_FULL
    mode = str(value).strip().lower()
    if not mode:
        return VALIDATION_MODE_FULL
    if mode not in VALIDATION_MODES:
        raise ValueError(
            f"Unknown validation_mode '{value}': use one of {', '.join(VALIDATION_MODES)}"
        )
    return mode


def validation_mode_of(obj) -> str:
    return coerce_validation_mode(getattr(obj, VALIDATION_MODE, None))


def require_validation_mode_reconcile(task_type, mode, reconcile) -> None:
    """Reject count_only with reconcile on entity_validate: a count-only run finds no rows to fix."""
    from gluesync_scheduler.models.models import TaskType

    if task_type != TaskType.ENTITY_VALIDATE:
        return
    if coerce_validation_mode(mode) == VALIDATION_MODE_COUNT_ONLY and reconcile:
        raise ValueError(
            "validation_mode count_only cannot be combined with validation_reconcile: "
            "a count-only run compares row counts and finds no difference to reconcile"
        )


def entity_validation_orm_kwargs(obj) -> Dict[str, Any]:
    return {
        VALIDATION_RECONCILE: bool(getattr(obj, VALIDATION_RECONCILE, False)),
        VALIDATION_MODE: validation_mode_of(obj),
    }


def entity_validation_http_payload(obj, entity_ids: Optional[Iterable[str]] = None) -> Dict[str, Any]:
    """Build the internal Chronos ``/validate`` JSON body from a job/event object."""
    ids = _coerce_id_list(entity_ids if entity_ids is not None else getattr(obj, "entity_ids", None))
    return {
        "entity_ids": ids,
        VALIDATION_RECONCILE: bool(getattr(obj, VALIDATION_RECONCILE, False)),
        VALIDATION_MODE: validation_mode_of(obj),
    }


def saved_settings_run_fields(response: Any) -> Optional[Dict[str, Any]]:
    """The ``POST /data-comparison/runs`` fields from a ``GET /data-comparison/settings`` answer.

    None when the entity has no saved settings (Core Hub leaves ``settings`` out). A saved WHERE
    condition left null means "the entity's own filter", while a run that is not saved reads null as
    "no filter": each null one takes the condition of ``defaults``, and a blank one stays blank.
    ``rawColumns`` is set by the Core Hub runner, never by a caller, so it is dropped.
    """
    if not isinstance(response, dict):
        return None
    kept = response.get("settings")
    saved = kept.get("settings") if isinstance(kept, dict) else None
    if not isinstance(saved, dict):
        return None
    defaults = response.get("defaults") if isinstance(response.get("defaults"), dict) else {}
    default_query = defaults.get("queryOptions") if isinstance(defaults.get("queryOptions"), dict) else {}

    fields = {key: saved[key] for key in _SAVED_SETTINGS_RUN_FIELDS if saved.get(key) is not None}
    query_options = dict(saved.get("queryOptions") or {})
    query_options.pop("rawColumns", None)
    for key in _WHERE_CONDITIONS:
        if query_options.get(key) is None and default_query.get(key) is not None:
            query_options[key] = default_query[key]
    fields["queryOptions"] = query_options
    fields["saveSettings"] = False
    return fields


def total_differences(run: Optional[Dict[str, Any]]) -> int:
    summary = run or {}
    return sum(
        _as_int(summary.get(key))
        for key in (
            "missingInSourceCount",
            "missingInTargetCount",
            "rowMismatchesCount",
            "schemaDifferencesCount",
        )
    )


def validation_run_summary(run: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Compact, JSON-safe view of a CoreHub run summary for job details / logs."""
    summary = run or {}
    return {
        "jobId": summary.get("jobId"),
        "status": summary.get("status"),
        "sourceRowsScanned": _as_int(summary.get("sourceRowsScanned")),
        "targetRowsScanned": _as_int(summary.get("targetRowsScanned")),
        "missingInSourceCount": _as_int(summary.get("missingInSourceCount")),
        "missingInTargetCount": _as_int(summary.get("missingInTargetCount")),
        "rowMismatchesCount": _as_int(summary.get("rowMismatchesCount")),
        "schemaDifferencesCount": _as_int(summary.get("schemaDifferencesCount")),
        "totalDifferences": total_differences(summary),
        "sourceRowsCount": _as_int(summary.get("sourceRowsCount")),
        "targetRowsCount": _as_int(summary.get("targetRowsCount")),
        "countOnly": bool(summary.get("countOnly", False)),
        "rowCountDifference": row_count_difference(summary),
        "errorCode": summary.get("errorCode"),
        "errorMessage": summary.get("errorMessage"),
    }


def row_count_difference(run: Optional[Dict[str, Any]]) -> int:
    """``sourceRowsCount - targetRowsCount``, as Core Hub reports it (computed when it does not)."""
    summary = run or {}
    if summary.get("rowCountDifference") is not None:
        return _as_int(summary.get("rowCountDifference"))
    return _as_int(summary.get("sourceRowsCount")) - _as_int(summary.get("targetRowsCount"))


def has_row_counts(run: Optional[Dict[str, Any]]) -> bool:
    """True when the summary carries ``rowCountDifference`` or both row counts to compute it from."""
    summary = run or {}
    if summary.get("rowCountDifference") is not None:
        return True
    return summary.get("sourceRowsCount") is not None and summary.get("targetRowsCount") is not None


def describe_count_difference(run: Optional[Dict[str, Any]]) -> str:
    """Human readable row counts, e.g. ``1000 source rows, 998 target rows``."""
    summary = run or {}
    return (
        f"{_as_int(summary.get('sourceRowsCount'))} source rows, "
        f"{_as_int(summary.get('targetRowsCount'))} target rows"
    )


def describe_differences(run: Optional[Dict[str, Any]]) -> str:
    """Human readable breakdown, e.g. ``3 only in source, 0 only in target, ...``."""
    summary = run or {}
    return (
        f"{_as_int(summary.get('missingInTargetCount'))} only in source, "
        f"{_as_int(summary.get('missingInSourceCount'))} only in target, "
        f"{_as_int(summary.get('rowMismatchesCount'))} mismatching rows, "
        f"{_as_int(summary.get('schemaDifferencesCount'))} schema differences"
    )


def _coerce_id_list(value: Any) -> List[str]:
    from gluesync_scheduler.models.ai_agent_run import parse_json_list

    parsed = parse_json_list(value) if not isinstance(value, (list, tuple, set)) else list(value)
    return [str(item).strip() for item in parsed if str(item).strip()]


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0
