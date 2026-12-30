#!/usr/bin/env python3
"""
Migration: Add missed_run_succeeded and missed_run_undone columns to scheduled_jobs table.

The first tells that the run noted in missed_run_at has succeeded, and is sent again only if the replay of
an older missed run undoes it; the second that this replay is sent. NULL, the value existing rows get, means
that the run noted there is still to do.
"""

import logging
from sqlalchemy import text

logger = logging.getLogger(__name__)


def add_missed_run_succeeded_column(engine):
    """Add the two nullable columns to scheduled_jobs, where the table lacks them."""
    with engine.connect() as conn:
        columns = {row[1] for row in conn.execute(text("PRAGMA table_info(scheduled_jobs)"))}
        if not columns:
            logger.info("Table scheduled_jobs does not exist, skipping missed_run_succeeded")
            return
        for column in ("missed_run_succeeded", "missed_run_undone"):
            if column in columns:
                logger.info("Column %s already exists, skipping", column)
                continue
            conn.execute(text(f"ALTER TABLE scheduled_jobs ADD COLUMN {column} BOOLEAN"))
            conn.commit()
            logger.info("Added %s column to scheduled_jobs", column)
