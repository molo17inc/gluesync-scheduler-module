#!/usr/bin/env python3
"""
Migration: keep the snapshot of the group_redo events stored by earlier releases.

The internal redo-group route used to run a snapshot whatever with_snapshot said, so a chained event or
a trigger flow event with the flag off (the API default) still took one. The route now follows the flag:
without this conversion those events would restart CDC from the current position and skip the changes made
while the group was stopped. with_snapshot is set on them, once; events created later keep what they ask.

Scheduled group_redo jobs always followed the flag, so scheduled_jobs is left alone.

Completion is recorded in the settings table (key group_redo_snapshot_kept), in the same transaction as
the conversion: running it again would turn the flag on for events created with it off on purpose.
"""

import logging
from datetime import datetime, timezone

from sqlalchemy import text

logger = logging.getLogger(__name__)

MARKER_KEY = "group_redo_snapshot_kept"
_EVENT_TABLES = ("chained_job_events", "trigger_flow_events")


def keep_group_redo_snapshot(engine):
    """Set with_snapshot on the stored group_redo events, once."""
    with engine.begin() as conn:
        tables = {row[0] for row in conn.execute(text("SELECT name FROM sqlite_master WHERE type='table'"))}
        if "settings" not in tables:
            logger.warning("Settings table does not exist, cannot record %s: skipping", MARKER_KEY)
            return
        if conn.execute(text("SELECT count(*) FROM settings WHERE key = :key"), {"key": MARKER_KEY}).scalar():
            logger.info("group_redo events already converted, skipping")
            return

        converted = 0
        for table in _EVENT_TABLES:
            if table in tables:
                converted += conn.execute(text(
                    f"UPDATE {table} SET with_snapshot = 1 "
                    "WHERE task_type = 'GROUP_REDO' AND (with_snapshot IS NULL OR with_snapshot = 0)"
                )).rowcount

        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
        conn.execute(
            text(
                "INSERT INTO settings (key, value, description, created_at, updated_at) "
                "VALUES (:key, :value, :description, :now, :now)"
            ),
            {
                "key": MARKER_KEY,
                "value": now,
                "description": "with_snapshot was set on the group_redo events stored before it was followed "
                               "(internal marker)",
                "now": now,
            },
        )
        logger.info("Set with_snapshot on %d existing group_redo events", converted)
