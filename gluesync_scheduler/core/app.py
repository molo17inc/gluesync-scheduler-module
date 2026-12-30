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
import logging
import os
import ssl
import json
import uvicorn
from datetime import datetime, timezone
from functools import lru_cache
from gluesync_scheduler.version import __version__
from fastapi import FastAPI, Request
import fastapi
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, Response, JSONResponse
from fastapi.encoders import jsonable_encoder
from starlette.middleware.base import BaseHTTPMiddleware
from typing import Any, Dict, List, Set

from gluesync_scheduler.api.router import router
from gluesync_scheduler.api.pipeline_router import router as pipeline_router
from gluesync_scheduler.api.settings_router import router as settings_router
from gluesync_scheduler.api.webhook_router import router as webhook_router
from gluesync_scheduler.api.trigger_router import router as trigger_router
from gluesync_scheduler.api.query_studio_router import router as query_studio_router
from gluesync_scheduler.core.gluesync_sdk_client import gluesync_sdk_client
from gluesync_scheduler.core.health import router as health_router
from gluesync_scheduler.core.job_changes import catch_up_ended, job_changes
from gluesync_scheduler.core.metrics import router as metrics_router
from gluesync_scheduler.core.path_resolver import resolve_gluesync_file
from gluesync_scheduler.core.run_reporter import reporter as run_event_reporter
from gluesync_scheduler.core.runs_in_progress import runs_ended, runs_in_progress
from gluesync_scheduler.core.stop_signal import watch_stop_signals
from gluesync_scheduler.db.url import db_url_for_logs
from gluesync_scheduler.services.job_service import JobService
from gluesync_scheduler.services.scheduler_service import scheduler_service, plan_missed_runs
from gluesync_scheduler.models.models import ScheduledJob
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker, Session

# Ensure Gluesync file paths resolve to supported locations
resolve_gluesync_file('GLUESYNC_LICENSE_FILE', 'gs-license.dat')
resolve_gluesync_file('GLUESYNC_SECURITY_CONFIG', 'security-config.json')

# Configure logging with rotation
logging.basicConfig(
    level=getattr(logging, os.getenv('LOG_LEVEL', 'INFO'), logging.INFO),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.handlers.RotatingFileHandler(
            filename=os.path.join(os.getenv('LOG_DIR', './logs'), "chronos.log"),
            maxBytes=100 * 1024 * 1024,  # 100MB per file
            backupCount=9  # 9 backup files + current = 10 files total (1GB max)
        )
    ]
)
logger = logging.getLogger(__name__)

# Define a safe JSON encoder to prevent recursion errors
class SafeJSONEncoder:
    """Custom JSON encoder that prevents recursion errors.
    
    This encoder creates a simplified representation of complex objects and limits the depth of nested objects
    to prevent maximum recursion depth errors.
    """
    def __init__(self, max_depth=10):
        self.max_depth = max_depth
        self.current_depth = 0
        self.visited = set()  # Keep track of objects to detect cycles
    
    def encode(self, obj: Any) -> Any:
        """Safely encode an object to prevent recursion errors"""
        # Base case: Return primitives directly
        if obj is None or isinstance(obj, (str, int, float, bool)):
            return obj
        
        # Check for recursion depth limit
        if self.current_depth >= self.max_depth:
            return str(obj)[:100] + "..." if len(str(obj)) > 100 else str(obj)
        
        # Check for cycles
        obj_id = id(obj)
        if obj_id in self.visited:
            return f"<Circular reference to {type(obj).__name__} at {hex(obj_id)}>"
        
        self.visited.add(obj_id)
        self.current_depth += 1
        
        try:
            # Handle different types
            if isinstance(obj, dict):
                result = {}
                for k, v in list(obj.items())[:20]:  # Limit number of items
                    k_str = str(k) if not isinstance(k, (str, int, float, bool)) else k
                    result[k_str] = self.encode(v)
                if len(obj) > 20:
                    result["..."] = f"<{len(obj) - 20} more items>"
                return result
            
            elif isinstance(obj, (list, tuple, set)):
                result = []
                for item in list(obj)[:20]:  # Limit number of items
                    result.append(self.encode(item))
                if len(obj) > 20:
                    result.append(f"<{len(obj) - 20} more items>")
                return result
            
            # Handle other objects by converting them to a string representation
            return str(obj)[:100] + "..." if len(str(obj)) > 100 else str(obj)
        
        finally:
            # Clean up
            self.visited.remove(obj_id)
            self.current_depth -= 1

# Custom middleware to handle recursion errors in responses
class SafeJSONMiddleware(BaseHTTPMiddleware):
    """Middleware that prevents recursion errors in JSON responses"""
    
    async def dispatch(self, request: Request, call_next):
        try:
            # Process the request normally
            response = await call_next(request)
            return response
        except RecursionError as e:
            # If a recursion error occurs, return a simplified error response
            logger.error(f"Recursion error in response: {str(e)}")
            return JSONResponse(
                status_code=500,
                content={
                    "error": "Internal server error",
                    "message": "Response too complex to process",
                    "detail": str(e),
                    "timestamp": datetime.now().isoformat()
                }
            )

# Create a custom JSON Response class that uses our safe encoder
class SafeJSONResponse(JSONResponse):
    """Custom JSONResponse that uses SafeJSONEncoder to prevent recursion errors"""
    
    def render(self, content: Any) -> bytes:
        try:
            # First try with the default JSON encoder
            return super().render(content)
        except RecursionError:
            # If that fails, use our safe encoder
            logger.warning("Using SafeJSONEncoder to handle complex response")
            encoder = SafeJSONEncoder()
            safe_content = encoder.encode(content)
            return super().render(safe_content)

# Create FastAPI app
app = FastAPI(
    title="Gluesync Scheduler Module",
    description="API for scheduling and managing pipelines in Gluesync",
    version="1.0.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    openapi_url="/api/openapi.json",
    default_response_class=SafeJSONResponse  # Use our safe response class by default
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Add the SafeJSONMiddleware to prevent recursion errors
app.add_middleware(SafeJSONMiddleware)

# Middleware to catch any uncaught exceptions
async def catch_exceptions_middleware(request: Request, call_next):
    try:
        return await call_next(request)
    except Exception as e:
        logger.error(f"Uncaught exception: {str(e)}")
        return Response(
            content=json.dumps({"detail": f"Internal server error: {str(e)}"}),
            status_code=500,
            media_type="application/json"
        )

# Middleware to redirect HTTP to HTTPS when SSL_ENABLED is true
class HTTPSRedirectMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        # Only redirect if SSL is enabled and the request is not using HTTPS
        ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
        if ssl_enabled and request.url.scheme != "https":
            # Get the host from the request
            host = request.headers.get("host", "")
            
            # If the host includes a port, remove it
            if ":" in host:
                host = host.split(":")[0]
            
            # Determine the HTTPS port (default is 443)
            https_port = 443
            
            # If we're using a non-standard HTTPS port, include it in the redirect URL
            port_str = f":{https_port}" if https_port != 443 else ""
            
            # Construct the redirect URL
            redirect_url = f"https://{host}{port_str}{request.url.path}"
            if request.url.query:
                redirect_url += f"?{request.url.query}"
            
            # Return a temporary redirect response
            return RedirectResponse(url=redirect_url, status_code=307)
        
        # If not redirecting, continue with the request
        return await call_next(request)

# Add HTTPS redirect middleware if SSL is enabled
ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
if ssl_enabled:
    app.add_middleware(HTTPSRedirectMiddleware)

# Add exception handling middleware
app.middleware("http")(catch_exceptions_middleware)

def _ssl_enabled_flag() -> bool:
    return os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')


def _print_version_banner():
    """Display version at startup"""
    print(f"\n{'='*80}")
    print(f"Gluesync Chronos module v{__version__}")
    print(f"{'='*80}\n")


def _ensure_runtime_dirs():
    """Create necessary directories"""
    os.makedirs(os.getenv('DATA_DIR', './data'), exist_ok=True)
    os.makedirs(os.getenv('LOG_DIR', './logs'), exist_ok=True)
    os.makedirs(os.getenv('CRON_LOG_DIR', './logs'), exist_ok=True)


def _resolve_db_url() -> str:
    """Use DB_URL when provided, otherwise the SQLite file under DATA_DIR"""
    db_url = os.getenv('DB_URL')
    if not db_url:
        # Convert relative path to absolute path for consistency
        abs_data_dir = os.path.abspath(os.getenv('DATA_DIR', './data'))
        db_url = f'sqlite:///{abs_data_dir}/scheduler.db'
        logger.info(f"Using absolute database path: {abs_data_dir}/scheduler.db")
    return db_url


def _log_sqlite_file_state(db_url: str):
    """For SQLite, verify the database file"""
    if not db_url.startswith('sqlite:'):
        return
    db_path = db_url.replace('sqlite:///', '')
    # Handle Windows paths
    if ':' in db_path and len(db_path) > 2 and db_path[1] == ':':
        db_path = db_path[2:]  # Remove the leading / from /C:/path

    db_path = os.path.abspath(db_path)
    logger.info(f"DATABASE: Resolved database file path: {db_path}")

    # Check if database file exists
    if os.path.exists(db_path):
        db_size = os.path.getsize(db_path)
        logger.info(f"DATABASE: Database file exists, size: {db_size} bytes")
    else:
        logger.info("DATABASE: Database file does not exist, it will be created")


def _init_database(db_url: str):
    try:
        logger.info("Verifying database schema...")
        logger.info("DATABASE: Application DB_URL: %s", db_url_for_logs(db_url))
        _log_sqlite_file_state(db_url)

        from gluesync_scheduler.db.migrate import prepare_database
        prepare_database()
    except Exception as e:
        logger.exception(f"Error initializing database: {e}")
        # Continue startup even if there's an error, as the schema might be partially functional


def _log_timezone_setting(settings_service):
    """Load the timezone setting from the database"""
    timezone_setting = settings_service.get_setting_by_key("timezone")
    if timezone_setting and timezone_setting.value:
        logger.info(f"SSL_ENABLED before timezone update: {_ssl_enabled_flag()}")
        timezone_value = timezone_setting.value
        logger.info(f"Updated TIMEZONE to: {timezone_value}")
        logger.info(f"SSL_ENABLED after timezone update: {_ssl_enabled_flag()}")
        logger.info(f"Loaded timezone from database: {timezone_value}")


def _apply_default_settings(db):
    try:
        from gluesync_scheduler.services.settings_service import SettingsService
        settings_service = SettingsService(db)

        created_settings = settings_service.initialize_default_settings()
        if created_settings:
            logger.info("Initialized default settings")
        else:
            logger.info("Default settings already exist")

        _log_timezone_setting(settings_service)
    except Exception as e:
        logger.warning(f"Could not initialize settings (table may be empty): {e}")


def _init_default_settings():
    try:
        from gluesync_scheduler.db.database import SessionLocal
        db = SessionLocal()

        # Check if settings table exists
        from sqlalchemy import inspect
        inspector = inspect(db.get_bind())

        logger.info(f"SSL_ENABLED before settings service: {_ssl_enabled_flag()}")

        if 'settings' in inspector.get_table_names():
            _apply_default_settings(db)
        else:
            logger.warning("Settings table does not exist yet. Will be created when settings are first saved.")

        db.close()
    except Exception as e:
        logger.exception(f"Error initializing settings: {e}")
        logger.warning("The application will continue with default settings")
        db.close()


def _log_sdk_corehub_url():
    """Extract the CoreHub URL from the SDK client"""
    if hasattr(gluesync_sdk_client, 'corehub_url') and gluesync_sdk_client.corehub_url:
        corehub_url = gluesync_sdk_client.corehub_url
        logger.info(f"Extracted CoreHub URL from SDK client: {corehub_url}")
        logger.info(f"CoreHub URL from SDK client: {corehub_url}")


def _log_corehub_url_from_discovery():
    """Try to extract the CoreHub URL directly from the SDK client connection"""
    client = getattr(gluesync_sdk_client, '_client', None)
    if not client:
        return
    discovery_result = getattr(client, '_discovery_result', None)
    if not discovery_result:
        return
    host = discovery_result.get('host')
    port = discovery_result.get('port', 1717)
    use_ssl = discovery_result.get('ssl', False)

    if host:
        scheme = "https" if use_ssl else "http"
        logger.info(f"Extracted CoreHub URL from discovery result: {scheme}://{host}:{port}")


def _log_configured_corehub_url():
    gluesync_host = os.getenv('GLUESYNC_HOST', '')
    if gluesync_host:
        logger.info(f"CoreHub URL is set to: {gluesync_host}")
    else:
        logger.warning("CoreHub URL is not set yet. Will attempt to extract it from the SDK client.")
        _log_corehub_url_from_discovery()


async def _init_sdk_client():
    try:
        logger.info("Initializing Gluesync SDK client...")
        gluesync_sdk_client.allow_logins()
        await gluesync_sdk_client.initialize()
        logger.info("Gluesync SDK client initialized successfully")

        # Wait a short time to ensure the SDK client has had time to extract the CoreHub URL
        await asyncio.sleep(0.5)

        _log_sdk_corehub_url()
        _log_configured_corehub_url()

        # Create a CoreHubClient instance to initialize the singleton with the URL
        from gluesync_scheduler.core.play_pause import CoreHubClient
        CoreHubClient()
        logger.info("Initialized CoreHubClient singleton for later use")
    except Exception as e:
        logger.exception(f"Failed to initialize Gluesync SDK client: {e}")
        logger.warning("The application will continue, but some functionality may be limited")


def _start_health_check():
    """Start the CoreHub health check background task"""
    try:
        from gluesync_scheduler.core.health_check import health_check
        health_check.start()
        logger.info("CoreHub health check started (interval=%ds)", health_check._interval)
    except Exception as e:
        logger.warning(f"Failed to start CoreHub health check (non-fatal): {e}")


def _schedule_job(db, job, missed_run, now):
    """Schedule the job's fires after now; missed_run is its run to replay, or None."""
    job_id = scheduler_service.create_job(job, after=now)
    logger.info("Loaded job '%s' (ID: %s) into scheduler with scheduler ID: %s", job.name, job.id, job_id)

    # Update the command field to store the scheduler job ID
    job.command = f"Scheduled job ID: {job_id}"

    # The persisted next_run may be a fire time that passed while Chronos was down
    next_run = scheduler_service.next_fire_time(job.id)
    if next_run is not None:
        job.next_run = next_run
    # In the same commit: from here on this is the evidence of the miss, until the replay has run
    if missed_run is not None and not missed_run.sent_again:
        job.forget_missed_run()
        job.missed_run_at = missed_run.fire_time
    elif missed_run is None and (job.missed_run_undone or not job.missed_run_succeeded):
        job.forget_missed_run()
    db.commit()


def _load_job(db, job_id, may_be_killed):
    """Schedule one job as it is stored now; returns its run to replay, if any. Never raises: the others follow."""
    from gluesync_scheduler.services.run_events import report_skipped_runs
    missed_runs = []
    try:
        with job_changes:
            # An API request may have changed or deleted the job since the load began
            job = db.get(ScheduledJob, job_id, populate_existing=True)
            if job is None or not job.enabled:
                logger.info("Not loading job %s: it was disabled or deleted since the load began", job_id)
                return []
            # Just before scheduling, which refreshes next_run, the evidence of a missed fire. A fire that came
            # due since the load began is missed too: the load holds the loop the scheduler fires on
            now = datetime.now(timezone.utc)
            skipped = []
            missed_runs = plan_missed_runs([job], now, skipped=skipped)
            report_skipped_runs([job], [run for run in skipped if not run.sent_again])
            if missed_runs and may_be_killed(job):
                logger.error("Job %s '%s' is not replayed for its run due at %s: Chronos may have been killed during it",
                             job.id, job.name, missed_runs[0].fire_time)
                missed_runs = []
            # The miss is stored also while a run of the job is in progress, which may still be killed
            _schedule_job(db, job, missed_runs[0] if missed_runs else None, now)
    except Exception:
        db.rollback()  # else the session refuses the jobs after this one
        logger.exception("Failed to load job %s into scheduler", job_id)
    return missed_runs


def _load_enabled_jobs(db, engine):
    from sqlalchemy import inspect
    inspector = inspect(engine)
    if 'scheduled_jobs' not in inspector.get_table_names():
        logger.warning("scheduled_jobs table does not exist yet. No jobs to load.")
        return []

    from gluesync_scheduler.services.killed_runs import settle_killed_runs
    may_be_killed = settle_killed_runs(db)  # before the missed runs, which a killed run looks like

    job_ids = db.scalars(select(ScheduledJob.id).where(ScheduledJob.enabled.is_(True))).all()
    if not job_ids:
        logger.info("No enabled jobs found to load into scheduler")
        return []

    logger.info("Found %s enabled job(s) to load into scheduler", len(job_ids))
    missed_runs = [run for job_id in job_ids for run in _load_job(db, job_id, may_be_killed)]
    missed_runs.sort(key=lambda run: run.fire_time)  # across jobs: an enter precedes its exit
    if not missed_runs:
        scheduler_service.forget_settled_runs()  # else the catch-up does, at its end
    logger.info("Finished loading existing jobs into scheduler")
    return missed_runs


def _load_existing_jobs():
    """Load existing jobs into the scheduler; returns the runs missed while Chronos was down"""
    catch_up_ended.clear()
    missed_runs = []
    try:
        logger.info("Loading existing jobs into scheduler...")
        from gluesync_scheduler.db.database import engine, SessionLocal

        db = SessionLocal()
        try:
            missed_runs = _load_enabled_jobs(db, engine)
        finally:
            db.close()
    except Exception as e:
        logger.exception(f"Error loading jobs into scheduler: {e}")
        logger.warning("The scheduler will continue, but existing jobs may not be loaded")
    if not missed_runs:
        catch_up_ended.set()  # there is none; else it ends after the last replay
    return missed_runs


# Strong reference: the event loop only keeps weak references to tasks
_catchup_task = None


def _start_catchup(missed_runs):
    """Replay the runs missed while Chronos was down in the background, without delaying startup"""
    global _catchup_task
    if not missed_runs:
        return
    try:
        logger.info(f"Replaying {len(missed_runs)} run(s) missed while Chronos was down")
        _catchup_task = asyncio.create_task(scheduler_service.run_missed(missed_runs))
    except Exception as e:
        logger.exception(f"Failed to start the replay of missed runs: {e}")


def _log_configuration(db_url: str):
    logger.info(f"Host: {os.getenv('HOST', '0.0.0.0')}")
    logger.info(f"Port: {int(os.getenv('PORT', '8000'))}")
    logger.info("Database URL: %s", db_url_for_logs(db_url))
    logger.info(f"SSL Enabled: {_ssl_enabled_flag()}")
    logger.info(f"CoreHub URL: {os.getenv('GLUESYNC_HOST', '')}")
    logger.info(f"Gluesync Module Tag: {os.getenv('GLUESYNC_MODULE_TAG', 'chronos')}")
    logger.info(f"Gluesync License File: {os.getenv('GLUESYNC_LICENSE_FILE', '/opt/gluesync/shared/gs-license.dat')}")
    logger.info(f"Gluesync Security Config: {os.getenv('GLUESYNC_SECURITY_CONFIG', '/opt/gluesync/shared/security-config.json')}")


async def _cleanup_stale_webhooks():
    """Remove or correct the webhooks in CoreHub that no longer match the stored chains and trigger flows"""
    try:
        from gluesync_scheduler.services.chain_execution_service import ChainExecutionService
        changed = await ChainExecutionService.cleanup_stale_webhooks()
        if changed:
            logger.info("Startup cleanup removed, replaced or added %d webhook(s) in CoreHub", changed)
    except Exception as e:
        logger.warning("Stale webhook cleanup failed (non-fatal): %s", e)


async def _reregister_platform_webhooks():
    """Bring every platform-event trigger flow webhook in Core Hub up to date (secret header)."""
    try:
        from gluesync_scheduler.services.chain_execution_service import chain_execution_service
        done = await chain_execution_service.reregister_platform_event_webhooks()
        if done:
            logger.info("Startup re-registered %d platform event webhook(s) in CoreHub", done)
    except Exception as e:
        logger.warning("Platform event webhook re-registration failed (non-fatal): %s", e)


# Strong reference to the Core Hub link task (see _corehub_link)
_corehub_link_task = None


async def _corehub_link():
    """Connect to Core Hub, then start what needs it, in the order startup used to run it.

    The SDK client retries the connection forever. It runs in the background so the HTTP
    server listens right away: /health then reports "degraded" (HTTP 200) while Core Hub
    cannot be reached, instead of nothing listening on the port. With the connection in
    startup_event, an unreachable Core Hub (firewall between the containers, licence
    rejected, Core Hub still starting) kept uvicorn from binding, so the Docker HEALTHCHECK
    probe was refused, the container turned unhealthy and the proxy dropped /chronos.
    """
    try:
        await _init_sdk_client()
        _start_health_check()
        missed_runs = _load_existing_jobs()
        logger.info("Gluesync Scheduler Module connected to Core Hub and loaded its jobs")
        _start_catchup(missed_runs)
        await _cleanup_stale_webhooks()
        await _reregister_platform_webhooks()
    except asyncio.CancelledError:
        logger.info("Core Hub link cancelled before it completed")
        raise
    except Exception as e:
        logger.exception(f"Core Hub link failed: {e}")


@app.on_event("startup")
async def startup_event():
    """Initialize resources on startup"""
    global _corehub_link_task
    _print_version_banner()
    logger.info("Starting Gluesync Chronos module...")
    watch_stop_signals()

    _ensure_runtime_dirs()
    db_url = _resolve_db_url()
    _init_database(db_url)
    _init_default_settings()
    _log_configuration(db_url)

    # Core Hub may be unreachable for a long time: never hold the HTTP server back for it
    _corehub_link_task = asyncio.create_task(_corehub_link())
    logger.info("Gluesync Scheduler Module started successfully (connecting to Core Hub in the background)")


# Together they stay below the default grace period of a container (10 seconds)
RUNS_TIMEOUT_SECONDS = 5  # for the runs in progress to end
RUN_EVENTS_TIMEOUT_SECONDS = 1  # for Core Hub to receive the events of those runs
SDK_DISCONNECT_TIMEOUT_SECONDS = 3  # for Core Hub to answer the closing handshake


async def _stop_scheduler():
    """Stop firing jobs, without waiting for the runs in progress.

    AsyncIOScheduler.shutdown() only queues the shutdown on this loop and returns; its executor
    ignores wait=True. A run in progress goes on in its thread (see _disconnect_sdk). A scheduled
    run still queued for a thread is dropped: its persisted next_run is still due, so the next
    start replays it as a missed run.
    """
    scheduler = getattr(scheduler_service, 'scheduler', None)
    if not scheduler:
        return
    logger.info("Shutting down scheduler...")
    scheduler.shutdown(wait=False)
    await asyncio.sleep(0)  # let the queued shutdown run
    logger.info("Scheduler shut down (APScheduler logs a run still in progress as cancelled)")


async def _disconnect_sdk():
    """Disconnect from Core Hub, unless a run still needs the connection.

    A group job calls Core Hub from its own thread: without the SDK token the rest of its groups
    would fail. The wait leaves the loop free, since a run may need it.
    """
    try:
        async with asyncio.timeout(RUNS_TIMEOUT_SECONDS):
            await runs_ended()
    except asyncio.TimeoutError:
        logger.warning("%d job run(s) still in progress after %s seconds: leaving the Core Hub connection "
                       "to them, it closes with the process", runs_in_progress(), RUNS_TIMEOUT_SECONDS)
        return
    # The end of those runs is reported to Core Hub with the SDK token too
    try:
        # flush() has the same limit, but it does not start while every worker thread is busy
        await asyncio.wait_for(asyncio.to_thread(run_event_reporter.flush, RUN_EVENTS_TIMEOUT_SECONDS),
                               timeout=RUN_EVENTS_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        logger.warning("Run events not confirmed by Core Hub within %s second(s), leaving them",
                       RUN_EVENTS_TIMEOUT_SECONDS)
    try:
        await asyncio.wait_for(gluesync_sdk_client.shutdown(), timeout=SDK_DISCONNECT_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        logger.warning("Core Hub did not close the connection within %s seconds, leaving it",
                       SDK_DISCONNECT_TIMEOUT_SECONDS)


@app.on_event("shutdown")
async def shutdown_event():
    """Clean up resources on shutdown"""
    logger.info("Shutting down Gluesync Scheduler Module...")

    # Stop the Core Hub link if it is still connecting
    if _corehub_link_task is not None and not _corehub_link_task.done():
        _corehub_link_task.cancel()

    # Then what starts runs. The stop signal already holds back new ones (see stop_signal.py)
    if _catchup_task is not None and not _catchup_task.done():
        _catchup_task.cancel()
    try:
        await _stop_scheduler()
    except Exception:
        logger.exception("Error shutting down scheduler")

    # Stop the CoreHub health check
    try:
        from gluesync_scheduler.core.health_check import health_check
        await health_check.stop()
    except Exception:
        logger.exception("Error stopping CoreHub health check")

    # Shutdown the CoreHub introspector httpx client (if it was ever
    # materialised). Uses lazy import so the security module is not
    # loaded on shutdown paths that never called it.
    try:
        from gluesync_scheduler.security.corehub_introspect import (
            get_introspector,
        )

        await get_introspector().aclose()
    except Exception:
        logger.exception("Error closing CoreHub introspector client")

    # Shutdown the Gluesync SDK client
    try:
        await _disconnect_sdk()
    except Exception:
        logger.exception("Error shutting down Gluesync SDK client")

    # Drop the run events still queued for Core Hub (best effort, GS-1495). Last, since the runs that
    # were in progress report their end
    try:
        run_event_reporter.shutdown()
    except Exception:
        logger.exception("Error stopping the run event reporter")

# Middleware class for HTTPS redirection is defined above

# Include the API routers
app.include_router(router, prefix="/api")
app.include_router(settings_router, prefix="/api")
app.include_router(pipeline_router, prefix="/api")
app.include_router(webhook_router, prefix="/api")
app.include_router(trigger_router, prefix="/api")
app.include_router(query_studio_router, prefix="/api")

# Liveness probe for the container HEALTHCHECK: root level on purpose, so the
# proxy routes that publish /api/ do not expose it.
app.include_router(health_router)
# Prometheus scrape endpoint, root level for the same reason as /health: Prometheus
# reaches it on the internal network, the proxy never publishes it.
app.include_router(metrics_router)


# Collection routes are declared with a trailing slash, and FastAPI answers the
# slashless form with a 307 to the canonical path. Behind the reverse proxy that
# redirect target loses the `/chronos` mount prefix, so the client retries
# against a different origin and drops the session cookie, ending up with a 401.
# Rewrite the path in-process instead: the original request, and its
# credentials, reach the route untouched.
@lru_cache(maxsize=1)
def _canonical_collection_paths() -> Set[str]:
    # Resolved on the first request, so routes registered after this point are
    # covered as well.
    return {
        route.path
        for route in app.router.routes
        if getattr(route, "path", "").endswith("/")
    }


class CollectionPathMiddleware(BaseHTTPMiddleware):
    """Match collection routes whether or not the caller sent a trailing slash."""

    async def dispatch(self, request: Request, call_next):
        path = request.scope.get("path", "")
        if not path.endswith("/") and f"{path}/" in _canonical_collection_paths():
            request.scope["path"] = f"{path}/"

        return await call_next(request)


app.add_middleware(CollectionPathMiddleware)

# Custom JSON encoder to handle datetime objects
class JSONEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime):
            # Ensure datetime has timezone information
            if obj.tzinfo is None:
                obj = obj.replace(tzinfo=timezone.utc)
            return obj.isoformat()
        return super().default(obj)

# Override FastAPI's default JSON encoder.
# Keep a reference to the original: the lambda must not look it up through
# fastapi.encoders at call time, because by then that attribute is the lambda itself
# and every call (e.g. OpenAPI generation) would recurse forever.
_original_jsonable_encoder = fastapi.encoders.jsonable_encoder
fastapi.encoders.jsonable_encoder = lambda obj, *args, **kwargs: json.loads(
    json.dumps(_original_jsonable_encoder(obj, *args, **kwargs), cls=JSONEncoder)
)

# Root endpoint that redirects to API documentation
@app.get("/")
async def root():
    return RedirectResponse(url="/api/docs")

def create_ssl_context():
    """Create SSL context with relaxed protocol settings for broader client compatibility"""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certfile=os.getenv('SSL_CERT_FILE'), keyfile=os.getenv('SSL_KEY_FILE'))
    
    # Set the minimum TLS version to TLS 1.0 for broader compatibility
    # This is less secure but may be necessary for some clients
    context.minimum_version = ssl.TLSVersion.TLSv1
    
    # Enable all available cipher suites for maximum compatibility
    # This is less secure but may be necessary for some clients
    context.set_ciphers('ALL')
    
    return context

def extract_from_pkcs12():
    """Extract certificate and key from PKCS12 file if available"""
    # Resolve security config file with fallbacks
    gluesync_security_config, config_exists = resolve_gluesync_file(
        'GLUESYNC_SECURITY_CONFIG', 'security-config.json'
    )
    if not config_exists:
        logger.warning(f"Security config file not found: {gluesync_security_config}")
        return None, None
    
    try:
        # Load the security config
        with open(gluesync_security_config, 'r') as f:
            security_config = json.load(f)
        
        # Check if SSL is configured
        if 'ssl' not in security_config or 'sslCertificatePath' not in security_config['ssl']:
            logger.warning("SSL not configured in security config")
            return None, None
        
        # Get the certificate path and password
        cert_path = security_config['ssl']['sslCertificatePath']
        cert_password = security_config['ssl'].get('certificatePassword', '')
        
        if not os.path.exists(cert_path):
            logger.warning(f"Certificate file not found: {cert_path}")
            return None, None
        
        # Check if the certificate is a PKCS12 file (usually .p12 or .pfx, but may be .jks in Gluesync)
        if cert_path.endswith('.p12') or cert_path.endswith('.pfx') or cert_path.endswith('.jks'):
            logger.info(f"Extracting certificate and key from PKCS12 file: {cert_path}")
            
            # Create temporary files for the extracted certificate and key
            cert_file = os.path.join(os.path.dirname(cert_path), 'temp_cert.pem')
            key_file = os.path.join(os.path.dirname(cert_path), 'temp_key.pem')
            
            # Extract the certificate and key using OpenSSL
            # For .jks files, we need to convert to PKCS12 first, but in this case we assume
            # the .jks file is actually a PKCS12 file with a .jks extension (as is common in Gluesync)
            
            # Extract the certificate
            os.system(f'openssl pkcs12 -in "{cert_path}" -out "{cert_file}" -nokeys -passin pass:"{cert_password}"')
            
            # Extract the key
            os.system(f'openssl pkcs12 -in "{cert_path}" -out "{key_file}" -nocerts -nodes -passin pass:"{cert_password}"')
            
            # Check if the extraction was successful
            if os.path.exists(cert_file) and os.path.exists(key_file):
                logger.info(f"Certificate and key extracted successfully")
                
                # Register cleanup function to remove temporary files on shutdown
                @app.on_event("shutdown")
                async def cleanup_temp_files():
                    try:
                        if os.path.exists(cert_file):
                            os.remove(cert_file)
                        if os.path.exists(key_file):
                            os.remove(key_file)
                        logger.info("Temporary certificate and key files removed")
                    except Exception as e:
                        logger.error(f"Error removing temporary files: {e}")
                
                return cert_file, key_file
            else:
                logger.error("Failed to extract certificate and key from PKCS12 file")
                return None, None
        else:
            logger.info(f"Certificate file is not a PKCS12 file: {cert_path}")
            return None, None
    except Exception as e:
        logger.error(f"Error extracting certificate and key from PKCS12 file: {e}")
        return None, None
