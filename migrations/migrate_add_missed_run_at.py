#!/usr/bin/env python3
"""
Migration: Add missed_run_at column to scheduled_jobs table.

It holds the fire time of a run missed while Chronos was down, from the start that
schedules the job again until the run is replayed. NULL, the value existing rows get,
means that no run waits for its replay.
"""

import logging
from sqlalchemy import text

logger = logging.getLogger(__name__)


def add_missed_run_at_column(engine):
    """Add the nullable missed_run_at column to scheduled_jobs, when the table lacks it."""
    with engine.connect() as conn:
        columns = {row[1] for row in conn.execute(text("PRAGMA table_info(scheduled_jobs)"))}
        if not columns:
            logger.info("Table scheduled_jobs does not exist, skipping missed_run_at")
            return
        if "missed_run_at" in columns:
            logger.info("Column missed_run_at already exists, skipping")
            return
        # DATETIME is the type create_all gives a UTCDateTime column
        conn.execute(text("ALTER TABLE scheduled_jobs ADD COLUMN missed_run_at DATETIME"))
        conn.commit()
        logger.info("Added missed_run_at column to scheduled_jobs")
