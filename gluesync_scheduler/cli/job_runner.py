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

import argparse
import json
import logging
import logging.handlers
import os
import requests
import sys
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List

from sqlalchemy import or_

# Add the parent directory to sys.path to allow imports from the package
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

# Ensure DATA_DIR is set correctly for Docker environment
os.environ['DATA_DIR'] = '/app/data'

# Disaster recovery (opt-in via GS_DR_CONTROL_URL): this process opens the database, so it
# exits right away, without opening it, when Core Hub is not the serving active node.
# Already active (a no-op) when imported by the Chronos server process.
from gluesync_scheduler import dr_guard
dr_guard.activate(wait=False)

from gluesync_scheduler.core.internal_auth import internal_headers, internal_http_timeout_seconds
from gluesync_scheduler.models.redo import REDO_TASK_TYPES, redo_http_timeout_seconds
from gluesync_scheduler.db.database import get_db, engine, Base
from gluesync_scheduler.db.url import db_url_for_logs
from gluesync_scheduler.models.models import ScheduledJob, TaskType, payload_for_logs
# Removed settings import as it's deprecated

# Ensure the database directory exists
db_url = os.getenv('DB_URL', 'sqlite:///./data/scheduler.db')
if db_url.startswith('sqlite:///'):
    db_path = db_url.replace('sqlite:///', '')
    os.makedirs(os.path.dirname(db_path), exist_ok=True)

# Initialize database schema if it doesn't exist
try:
    Base.metadata.create_all(bind=engine)
    print(f"Database schema initialized at {db_url_for_logs(db_url)}")
except Exception as e:
    print(f"Error initializing database schema: {e}")

# Configure logging
# Determine if we're running in Docker or locally
if os.path.exists('/app'):
    # Docker environment
    log_dir = "/app/logs"
else:
    # Local environment
    log_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "logs")

# Create logs directory
try:
    os.makedirs(log_dir, exist_ok=True)
except Exception as e:
    print(f"Warning: Could not create log directory {log_dir}: {e}")
    # Fallback to a directory we know we can write to
    log_dir = os.path.expanduser("~/gluesync_logs")
    os.makedirs(log_dir, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.handlers.RotatingFileHandler(
            filename=os.path.join(log_dir, "job_runner.log"),
            maxBytes=100 * 1024 * 1024,  # 100MB per file
            backupCount=9  # 9 backup files + current = 10 files total (1GB max)
        )
    ]
)
logger = logging.getLogger(__name__)

def setup_logging(job_identifier: str) -> str:
    """Set up logging for this job run"""
    # Create a job-specific log file
    log_file = os.path.join(log_dir, f"job_{job_identifier}.log")
    
    # Add a rotating file handler for this job
    file_handler = logging.handlers.RotatingFileHandler(
        filename=log_file,
        maxBytes=100 * 1024 * 1024,  # 100MB per file
        backupCount=9  # 9 backup files + current = 10 files total (1GB max)
    )
    file_handler.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
    logger.addHandler(file_handler)
    
    logger.info(f"Job {job_identifier} started at {datetime.now().isoformat()}")
    return log_file

def get_job_by_identifier(job_identifier: str) -> Optional[ScheduledJob]:
    """Get job details from the database using the job identifier"""
    logger.info(f"Getting job details for {job_identifier}")
    
    try:
        # Create a new database session
        db = next(get_db())
        
        # Query the job by its identifier
        job = db.query(ScheduledJob).filter(ScheduledJob.cron_job_identifier == job_identifier).first()
        
        if not job:
            logger.error(f"Job with identifier {job_identifier} not found in the database")
            return None
        
        logger.info(f"Found job: {job.name} (ID: {job.id})")
        
        # Close the database session
        db.close()
        
        return job
    except Exception as e:
        logger.error(f"Error getting job details: {str(e)}")
        return None

def update_job_status(job_identifier: str, success: bool, error_message: Optional[str] = None,
                      started_at: Optional[datetime] = None) -> bool:
    """
    Update the job status in the database.

    started_at is when the run started, the time JobService.run_job stores too: a fire that came
    due during the run is later than last_run, so the next start can tell that it was missed.
    Without it the current time is stored. A run that started before the last one on record
    changes nothing.
    """
    logger.info(f"Updating job status for {job_identifier}: success={success}")
    
    run_time = started_at or datetime.now(timezone.utc)
    values = {ScheduledJob.last_run: run_time}
    if success:
        values.update({
            ScheduledJob.last_successful_run: run_time,
            ScheduledJob.last_error_message: None,
            ScheduledJob.last_run_error_time: None,
        })
    else:
        values.update({
            ScheduledJob.last_error_message: error_message,
            ScheduledJob.last_run_error_time: run_time,
        })

    db = None
    try:
        db = next(get_db())
        job = db.query(ScheduledJob).filter(ScheduledJob.cron_job_identifier == job_identifier)
        if job.count() == 0:
            logger.error("Job with identifier %s not found in the database", job_identifier)
            return False

        # The server may have run a later fire meanwhile. The row describes the latest run: going back
        # would have that fire replayed, and would mix the outcomes of the two runs. The condition is in
        # the UPDATE because the server can store that fire at any moment
        if started_at is not None:
            job = job.filter(or_(ScheduledJob.last_run.is_(None), ScheduledJob.last_run <= started_at))
        updated = job.update(values, synchronize_session=False)
        db.commit()
        if updated:
            logger.info("Job status updated successfully")
        else:
            logger.warning("Job %s: a later run is on record, the status (success=%s) of the run started at %s "
                           "is not stored", job_identifier, success, run_time.isoformat())
        return True
    except Exception:
        logger.exception("Error updating job status")
        return False
    finally:
        if db is not None:
            db.close()


def _parse_json_id_list(raw_value, field_name: str) -> list:
    """Parse a JSON list field from the job row; return [] on missing/invalid."""
    if not raw_value:
        return []
    try:
        return json.loads(raw_value)
    except json.JSONDecodeError:
        logger.warning(f"Could not parse {field_name} JSON: {raw_value}")
        return []


def _job_runner_base_url() -> tuple:
    """Return (base_url, ssl_enabled) for internal API calls."""
    ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
    protocol = "https" if ssl_enabled else "http"
    host = os.getenv('HOST', '0.0.0.0')
    port = int(os.getenv('PORT', '8000'))
    base_url = f"{protocol}://{host}:{port}/api"
    logger.info(f"Using API URL: {base_url} (SSL: {ssl_enabled})")
    return base_url, ssl_enabled


# Task type -> pipeline API action for jobs addressed by the raw pipeline id.
_RAW_PIPELINE_ACTIONS = {
    TaskType.PIPELINE_START: "play",
    TaskType.ENTITY_START: "play",
    TaskType.PIPELINE_STOP: "pause",
    TaskType.ENTITY_STOP: "pause",
    TaskType.PIPELINE_SNAPSHOT: "one-time-snapshot",
    TaskType.ENTITY_SNAPSHOT: "one-time-snapshot",
    TaskType.PIPELINE_REDO: "redo",
    TaskType.ENTITY_REDO: "redo",
    TaskType.GROUP_START: "start-group",
    TaskType.GROUP_STOP: "stop-group",
    TaskType.GROUP_SNAPSHOT: "one-time-snapshot-group",
    TaskType.GROUP_REDO: "redo-group",
    TaskType.PIPELINE_ENTER_MAINTENANCE: "enter-maintenance",
    TaskType.PIPELINE_EXIT_MAINTENANCE: "exit-maintenance",
    TaskType.QUERY_STUDIO: "query-studio",
    TaskType.ENTITY_VALIDATE: "validate",
    TaskType.PIPELINE_AUDIT_START: "audit-start",
    TaskType.PIPELINE_AUDIT_STOP: "audit-stop",
    TaskType.PIPELINE_AUDIT_GROUP_START: "audit-group-start",
    TaskType.PIPELINE_AUDIT_GROUP_STOP: "audit-group-stop",
    TaskType.PIPELINE_AUDIT_PURGE: "audit-purge",
}
# Task type -> action for jobs whose pipeline id goes through pipeline_path_id()
# (they may target Core Hub rather than a real pipeline).
_PATH_ID_ACTIONS = {
    TaskType.AI_AGENT_RUN: "ai-agent-run",
    TaskType.BRAIN_REINDEX: "brain-reindex",
    TaskType.VISUALIZE_REFRESH: "visualize-refresh",
    TaskType.CORE_HUB_BACKUP: "corehub-backup",
}


def _endpoint_for_job(base_url: str, job: ScheduledJob) -> Optional[str]:
    """Map task type to pipeline API endpoint; return None if unknown."""
    action = _RAW_PIPELINE_ACTIONS.get(job.task_type)
    if action is not None:
        return f"{base_url}/pipelines/{job.pipeline_id}/{action}"
    action = _PATH_ID_ACTIONS.get(job.task_type)
    if action is not None:
        from gluesync_scheduler.models.ai_agent_run import pipeline_path_id
        return f"{base_url}/pipelines/{pipeline_path_id(job.pipeline_id)}/{action}"
    logger.error(f"Unknown task type: {job.task_type}")
    return None


_SNAPSHOT_TASKS = [
    TaskType.PIPELINE_START,
    TaskType.ENTITY_START,
    TaskType.GROUP_START,
    TaskType.PIPELINE_REDO,
    TaskType.ENTITY_REDO,
    TaskType.GROUP_REDO,
]
_SNAPSHOT_WRITE_METHOD_TASKS = [
    TaskType.GROUP_START,
    TaskType.GROUP_SNAPSHOT,
    TaskType.PIPELINE_SNAPSHOT,
    TaskType.ENTITY_SNAPSHOT,
    TaskType.PIPELINE_REDO,
    TaskType.ENTITY_REDO,
    TaskType.GROUP_REDO,
]
_GROUP_IDS_TASKS = [
    TaskType.GROUP_START,
    TaskType.GROUP_STOP,
    TaskType.GROUP_SNAPSHOT,
    TaskType.GROUP_REDO,
    TaskType.PIPELINE_AUDIT_GROUP_START,
    TaskType.PIPELINE_AUDIT_GROUP_STOP,
]


def _route_timeout_seconds(job: ScheduledJob, entity_ids: list, group_ids: list) -> float:
    """How long the internal route may take, before what a task type adds to it."""
    if job.task_type in REDO_TASK_TYPES:
        return redo_http_timeout_seconds(entity_ids, group_ids)
    return internal_http_timeout_seconds()


def _payload_for_job(job: ScheduledJob, entity_ids: list, group_ids: list) -> tuple:
    """Build JSON payload and request timeout for the job."""
    json_data = {}
    # As long as a scheduled run waits: giving up earlier reports a failure for a command that
    # Core Hub may still apply
    request_timeout = _route_timeout_seconds(job, entity_ids, group_ids)
    if job.task_type == TaskType.QUERY_STUDIO:
        from gluesync_scheduler.models.models import query_studio_http_payload
        json_data = query_studio_http_payload(job)
    if job.task_type == TaskType.AI_AGENT_RUN:
        from gluesync_scheduler.models.ai_agent_run import ai_agent_run_http_payload
        json_data = ai_agent_run_http_payload(job, wait=True)
    if job.task_type == TaskType.ENTITY_VALIDATE:
        from gluesync_scheduler.models.entity_validation import (
            entity_validation_http_payload,
            validation_http_timeout_seconds,
        )
        json_data = entity_validation_http_payload(job, entity_ids)
        request_timeout = max(request_timeout, validation_http_timeout_seconds(len(entity_ids)))
    if job.task_type == TaskType.BRAIN_REINDEX:
        from gluesync_scheduler.models.brain_reindex import brain_reindex_http_timeout_seconds
        request_timeout = max(request_timeout, brain_reindex_http_timeout_seconds())
    if job.task_type == TaskType.VISUALIZE_REFRESH:
        from gluesync_scheduler.models.visualize_refresh import visualize_internal_payload
        json_data = visualize_internal_payload(job)
    if job.task_type == TaskType.CORE_HUB_BACKUP:
        from gluesync_scheduler.models.corehub_backup import corehub_backup_internal_payload
        json_data = corehub_backup_internal_payload(job)

    if job.task_type == TaskType.PIPELINE_AUDIT_PURGE:
        from gluesync_scheduler.models.transactions_audit import (
            audit_purge_internal_payload,
            purge_http_timeout_seconds,
        )
        json_data = audit_purge_internal_payload(job.audit_older_than_days, entity_ids)
        request_timeout = max(request_timeout, purge_http_timeout_seconds())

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

    if group_ids and job.task_type in _GROUP_IDS_TASKS:
        json_data["group_ids"] = group_ids

    if job.with_snapshot and job.task_type in _SNAPSHOT_TASKS:
        json_data["with_snapshot"] = True

    if job.snapshot_write_method and job.task_type in _SNAPSHOT_WRITE_METHOD_TASKS:
        json_data["snapshot_write_method"] = job.snapshot_write_method

    return json_data, request_timeout


def _ssl_verify_flag(ssl_enabled: bool) -> bool:
    ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
    verify = not ssl_skip_verify if ssl_enabled else True
    logger.info(f"SSL verification: {verify}")
    return verify


def execute_job(job: ScheduledJob) -> bool:
    """Execute the job based on its type and parameters"""
    try:
        entity_ids = _parse_json_id_list(job.entity_ids, "entity_ids")
        group_ids = _parse_json_id_list(job.group_ids, "group_ids")

        base_url, ssl_enabled = _job_runner_base_url()
        endpoint = _endpoint_for_job(base_url, job)
        if endpoint is None:
            return False

        json_data, request_timeout = _payload_for_job(job, entity_ids, group_ids)

        logger.info(f"Executing job {job.cron_job_identifier} - {job.name}")
        logger.info(f"Endpoint: POST {endpoint}")

        from gluesync_scheduler.core.run_context import initiator_headers
        from gluesync_scheduler.services.run_events import context_for_job
        headers = {**internal_headers(), **initiator_headers(context_for_job(job))}
        verify = _ssl_verify_flag(ssl_enabled)

        logger.info("JSON Payload: %s", payload_for_logs(json_data))

        response = requests.post(
            endpoint,
            json=json_data,
            headers=headers,
            verify=verify,
            timeout=request_timeout
        )

        if response.status_code in [200, 202]:
            logger.info(f"Job executed successfully: {response.text}")
            return True
        logger.error(f"Job execution failed with status {response.status_code}: {response.text}")
        return False

    except Exception as e:
        logger.error(f"Error executing job: {str(e)}")
        return False


def run_job(job_identifier: str) -> bool:
    """Run a job by its identifier"""
    started_at = datetime.now(timezone.utc)
    # Set up logging for this job run
    log_file = setup_logging(job_identifier)
    
    logger.info(f"Starting job run for {job_identifier}")
    logger.info(f"Log file: {log_file}")
    
    try:
        # Get job details from the database
        job = get_job_by_identifier(job_identifier)
        
        if not job:
            logger.error(f"Job with identifier {job_identifier} not found in the database")
            return False
        
        # Check if the job is enabled
        if not job.enabled:
            logger.warning(f"Job {job_identifier} is disabled, skipping execution")
            return False
        
        # Execute the job
        success = execute_job(job)
        
        # Update the job status in the database
        if success:
            logger.info(f"Job {job_identifier} executed successfully")
            update_job_status(job_identifier, True, started_at=started_at)
        else:
            logger.error(f"Job {job_identifier} execution failed")
            update_job_status(job_identifier, False, "Job execution failed", started_at=started_at)
        
        return success
    except Exception as e:
        logger.error(f"Error running job {job_identifier}: {str(e)}")
        
        # Update the job status in the database
        try:
            update_job_status(job_identifier, False, str(e), started_at=started_at)
        except Exception as update_error:
            logger.error(f"Error updating job status: {str(update_error)}")
        
        return False

def check_crontab_for_job(job_identifier) -> bool:
    """Check if the job exists in the crontab"""
    try:
        # Run crontab -l to get the current crontab
        import subprocess
        result = subprocess.run(['crontab', '-l'], capture_output=True, text=True)
        
        if result.returncode != 0:
            logger.error(f"Error checking crontab: {result.stderr}")
            return False
        
        # Check if the job identifier is in the crontab
        if job_identifier in result.stdout:
            logger.info(f"Job {job_identifier} found in crontab")
            return True
        else:
            logger.warning(f"Job {job_identifier} not found in crontab")
            return False
    except Exception as e:
        logger.error(f"Error checking crontab: {str(e)}")
        return False

def main():
    """Main entry point for the job runner"""
    parser = argparse.ArgumentParser(description="Run a scheduled job by its identifier")
    parser.add_argument("job_identifier", help="The identifier of the job to run")
    parser.add_argument("--check-crontab", action="store_true", help="Check if the job exists in the crontab")
    parser.add_argument("--update-status", action="store_true", help="Update the job status without running it")
    parser.add_argument("--success", action="store_true", help="Mark the job as successful (for use with --update-status)")
    parser.add_argument("--error-message", help="Error message to store (for use with --update-status)")
    
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.handlers.RotatingFileHandler(
                filename=os.path.join(log_dir, "job_runner.log"),
                maxBytes=100 * 1024 * 1024,  # 100MB per file
                backupCount=9  # 9 backup files + current = 10 files total (1GB max)
            )
        ]
    )
    
    # Check if the job exists in the crontab
    if args.check_crontab:
        exists = check_crontab_for_job(args.job_identifier)
        sys.exit(0 if exists else 1)
    
    # Update the job status without running it
    if args.update_status:
        success = update_job_status(args.job_identifier, args.success, args.error_message)
        sys.exit(0 if success else 1)
    
    # Run the job
    success = run_job(args.job_identifier)
    
    # Exit with appropriate status code
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
