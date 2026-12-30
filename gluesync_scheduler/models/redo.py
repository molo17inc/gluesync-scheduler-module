#!/usr/bin/env python3
"""
 * This file is part of Gluesync Scheduler Module (aka Chronos).
 *
 * Copyright (C) 2026 MOLO17. All rights reserved.

How long a redo waits for the entities it has stopped, and how long its caller waits for the redo.
"""

import os

from gluesync_scheduler.core.internal_auth import internal_http_timeout_seconds
from gluesync_scheduler.models.models import TaskType

REDO_TASK_TYPES = (TaskType.PIPELINE_REDO, TaskType.ENTITY_REDO, TaskType.GROUP_REDO)


def redo_pause_timeout_seconds() -> float:
    """How long a redo waits for its entities to be paused."""
    return float(os.getenv("CHRONOS_REDO_PAUSE_TIMEOUT", "60"))


def redo_poll_seconds() -> float:
    return float(os.getenv("CHRONOS_REDO_POLL_INTERVAL", "5"))


def redo_http_timeout_seconds(entity_ids, group_ids) -> float:
    """Internal HTTP timeout of a redo: the route redoes the entities or groups one by one, each after its own wait."""
    targets = max(1, len(entity_ids or []), len(group_ids or []))
    return internal_http_timeout_seconds() + redo_pause_timeout_seconds() * targets
